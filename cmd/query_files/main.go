package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	tinysql "github.com/SimonWaldherr/tinySQL"
	"github.com/SimonWaldherr/tinySQL/exporter"
	"github.com/SimonWaldherr/tinySQL/resultutil"
)

const (
	defaultTenant       = "default"
	defaultCacheSize    = 256
	defaultQueryTimeout = 30 * time.Second
)

// defaultWorkers scales the -workers default to the machine instead of a
// fixed 4: a fixed default under-uses a large-core machine's parallel file
// loading and, on a 1-2 core machine, mildly oversubscribes it.
func defaultWorkers() int {
	if n := runtime.GOMAXPROCS(0); n > 0 {
		return n
	}
	return 1
}

type Config struct {
	Files               []string
	Query               string
	TableName           string
	Delimiter           string
	DelimiterCandidates []rune
	Interactive         bool
	Verbose             bool
	Output              string
	FuzzyImport         bool
	CacheEnabled        bool
	CacheSize           int
	ParallelLoad        bool
	MaxWorkers          int
	QueryTimeout        time.Duration
}

type loadJob struct {
	file      string
	tableName string
}

type Runner struct {
	db             *tinysql.DB
	tenant         string
	config         Config
	queryCache     *tinysql.QueryCache
	loadedTables   map[string]string
	loadedTablesMu sync.RWMutex
}

func main() {
	config, err := parseFlags()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(2)
	}

	if config.Interactive {
		runInteractiveMode(config)
		return
	}

	if len(config.Files) == 0 || strings.TrimSpace(config.Query) == "" {
		fmt.Fprintf(os.Stderr, "Error: both file and query are required in non-interactive mode\n")
		flag.Usage()
		os.Exit(2)
	}

	if err := executeQuery(config); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() (Config, error) {
	config := Config{}

	flag.StringVar(&config.Query, "query", "", "SQL query to execute")
	flag.StringVar(&config.TableName, "table", "", "Table name (default: filename without extension)")
	flag.StringVar(&config.Delimiter, "delimiter", "auto", "CSV delimiter: auto, comma, semicolon, tab, pipe, or single-char")
	flag.BoolVar(&config.Interactive, "interactive", false, "Run in interactive mode")
	flag.BoolVar(&config.Verbose, "verbose", false, "Verbose output with timing and statistics")
	flag.StringVar(&config.Output, "output", "table", "Output format: table, json, bson, csv")
	flag.BoolVar(&config.FuzzyImport, "fuzzy", true, "Enable fuzzy import for malformed files")
	flag.BoolVar(&config.CacheEnabled, "cache", true, "Enable query caching for better performance")
	flag.IntVar(&config.CacheSize, "cache-size", defaultCacheSize, "Query cache size (ignored when -cache=false)")
	flag.BoolVar(&config.ParallelLoad, "parallel", false, "Load files in parallel")
	flag.IntVar(&config.MaxWorkers, "workers", defaultWorkers(), "Number of parallel workers (with -parallel)")
	flag.DurationVar(&config.QueryTimeout, "query-timeout", defaultQueryTimeout, "Per-query timeout (0 disables timeout)")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "tinySQL query_files\n\n")
		fmt.Fprintf(os.Stderr, "Query CSV/JSON/BSON files with SQL from CLI or interactive mode.\n\n")
		fmt.Fprintf(os.Stderr, "Usage:\n")
		fmt.Fprintf(os.Stderr, "  %s [options] <file-or-dir> [more files/dirs]\n\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "Examples:\n")
		fmt.Fprintf(os.Stderr, "  %s -query \"SELECT * FROM users LIMIT 10\" users.csv\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "  %s -parallel -workers 8 -query \"SELECT * FROM users u JOIN orders o ON u.id=o.user_id\" users.csv orders.json\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "  %s -interactive ./data\n\n", os.Args[0])
		flag.PrintDefaults()
	}

	flag.Parse()
	config.Files = flag.Args()

	if err := normalizeConfig(&config); err != nil {
		return Config{}, err
	}
	return config, nil
}

func normalizeConfig(config *Config) error {
	config.Query = strings.TrimSpace(config.Query)
	config.TableName = sanitizeTableName(strings.TrimSpace(config.TableName))
	config.Output = strings.ToLower(strings.TrimSpace(config.Output))
	config.Delimiter = strings.TrimSpace(config.Delimiter)

	switch config.Output {
	case "table", "json", "bson", "csv":
	default:
		return fmt.Errorf("invalid output format %q (valid: table, json, bson, csv)", config.Output)
	}

	if config.MaxWorkers <= 0 {
		return fmt.Errorf("workers must be > 0")
	}
	if config.QueryTimeout < 0 {
		return fmt.Errorf("query-timeout must be >= 0")
	}

	delims, err := parseDelimiterSpec(config.Delimiter)
	if err != nil {
		return err
	}
	config.DelimiterCandidates = delims

	if config.CacheEnabled {
		if config.CacheSize < 0 {
			return fmt.Errorf("cache-size must be >= 0")
		}
		if config.CacheSize == 0 {
			config.CacheSize = defaultCacheSize
		}
	} else {
		config.CacheSize = 0
	}

	return nil
}

func parseDelimiterSpec(raw string) ([]rune, error) {
	raw = strings.ToLower(strings.TrimSpace(raw))
	switch raw {
	case "", "auto":
		return nil, nil
	case `\t`, `\\t`, "tab":
		return []rune{'\t'}, nil
	case "comma":
		return []rune{','}, nil
	case "semicolon", "semi":
		return []rune{';'}, nil
	case "pipe":
		return []rune{'|'}, nil
	}

	runes := []rune(raw)
	if len(runes) != 1 {
		return nil, fmt.Errorf("invalid delimiter %q (use auto, comma, semicolon, tab, pipe, or a single character)", raw)
	}
	return runes, nil
}

func newRunner(config Config) *Runner {
	r := &Runner{
		db:           tinysql.NewDB(),
		tenant:       defaultTenant,
		config:       config,
		loadedTables: make(map[string]string),
	}
	// A one-shot invocation executes exactly one query, so compiling into an
	// LRU cache only adds allocation and locking overhead. The interactive
	// shell, on the other hand, benefits when a query is run repeatedly.
	if config.CacheEnabled && config.Interactive {
		r.queryCache = tinysql.NewQueryCache(config.CacheSize)
	}
	return r
}

func executeQuery(config Config) error {
	runner := newRunner(config)
	if err := runner.loadInputs(config.Files, config.TableName); err != nil {
		return err
	}

	if config.Verbose {
		fmt.Fprintf(os.Stderr, "Executing query: %s\n", config.Query)
	}

	result, duration, err := runner.executeSQL(config.Query)
	if err != nil {
		return err
	}

	if result != nil {
		if err := outputResults(result, config.Output); err != nil {
			return err
		}
		if config.Verbose {
			fmt.Fprintf(os.Stderr, "\n(%d rows in %v)\n", len(result.Rows), duration)
		}
	}
	return nil
}

func (r *Runner) executeSQL(sqlText string) (*tinysql.ResultSet, time.Duration, error) {
	sqlText = strings.TrimSpace(sqlText)
	if sqlText == "" {
		return nil, 0, fmt.Errorf("sql must not be empty")
	}

	ctx := context.Background()
	cancel := func() {}
	if r.config.QueryTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, r.config.QueryTimeout)
	}
	defer cancel()

	start := time.Now()

	if r.queryCache != nil {
		compiled, err := r.queryCache.Compile(sqlText)
		if err != nil {
			return nil, time.Since(start), fmt.Errorf("parse error: %w", err)
		}
		result, err := tinysql.ExecuteCompiled(ctx, r.db, r.tenant, compiled)
		if err != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, time.Since(start), fmt.Errorf("query timeout after %s", r.config.QueryTimeout)
			}
			return nil, time.Since(start), fmt.Errorf("execute error: %w", err)
		}
		return result, time.Since(start), nil
	}

	stmt, err := tinysql.ParseSQL(sqlText)
	if err != nil {
		return nil, time.Since(start), fmt.Errorf("parse error: %w", err)
	}
	result, err := tinysql.Execute(ctx, r.db, r.tenant, stmt)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, time.Since(start), fmt.Errorf("query timeout after %s", r.config.QueryTimeout)
		}
		return nil, time.Since(start), fmt.Errorf("execute error: %w", err)
	}
	return result, time.Since(start), nil
}

func (r *Runner) loadInputs(inputs []string, explicitTable string) error {
	jobs, err := collectLoadJobs(inputs, explicitTable)
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		return fmt.Errorf("no supported files found to load")
	}

	if r.config.ParallelLoad && len(jobs) > 1 {
		return r.loadJobsParallel(jobs)
	}

	for _, job := range jobs {
		if r.config.Verbose {
			fmt.Fprintf(os.Stderr, "Loading %s into table '%s'...\n", job.file, job.tableName)
		}
		start := time.Now()
		if err := r.loadFile(job.file, job.tableName); err != nil {
			return fmt.Errorf("failed to load %s: %w", job.file, err)
		}
		if r.config.Verbose {
			fmt.Fprintf(os.Stderr, "✓ Loaded %s in %v\n", job.file, time.Since(start))
		}
	}
	return nil
}

func (r *Runner) loadJobsParallel(jobs []loadJob) error {
	workers := r.config.MaxWorkers
	if workers > len(jobs) {
		workers = len(jobs)
	}
	if workers <= 0 {
		workers = 1
	}

	jobCh := make(chan loadJob)
	done := make(chan struct{})
	var (
		firstErr error
		errOnce  sync.Once
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			close(done)
		})
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var job loadJob
				var ok bool
				select {
				case <-done:
					return
				case job, ok = <-jobCh:
					if !ok {
						return
					}
				}
				start := time.Now()
				err := r.loadFile(job.file, job.tableName)
				if err != nil {
					recordErr(fmt.Errorf("failed to load %s: %w", job.file, err))
					return
				}
				if r.config.Verbose {
					fmt.Fprintf(os.Stderr, "✓ Loaded %s in %v\n", job.file, time.Since(start))
				}
			}
		}()
	}

dispatch:
	for _, job := range jobs {
		select {
		case <-done:
			break dispatch
		case jobCh <- job:
		}
	}
	close(jobCh)

	wg.Wait()
	return firstErr
}

func collectLoadJobs(inputs []string, explicitTable string) ([]loadJob, error) {
	if len(inputs) == 0 {
		return nil, nil
	}

	files := make([]string, 0, len(inputs))
	for _, input := range inputs {
		expanded, err := expandInputPath(input)
		if err != nil {
			return nil, err
		}
		files = append(files, expanded...)
	}

	if len(files) == 0 {
		return nil, fmt.Errorf("no supported files found")
	}

	sort.Strings(files)
	uniqueFiles := make([]string, 0, len(files))
	seenFiles := make(map[string]struct{}, len(files))
	for _, file := range files {
		file = filepath.Clean(file)
		if _, seen := seenFiles[file]; seen {
			continue
		}
		seenFiles[file] = struct{}{}
		uniqueFiles = append(uniqueFiles, file)
	}
	if explicitTable != "" && len(uniqueFiles) > 1 {
		return nil, fmt.Errorf("-table can only be used with a single input file")
	}

	jobs := make([]loadJob, 0, len(uniqueFiles))
	tableSources := make(map[string]string, len(uniqueFiles))
	for _, file := range uniqueFiles {
		tableName := explicitTable
		if tableName == "" {
			tableName = getTableNameFromFile(file)
		}
		if previous, exists := tableSources[tableName]; exists {
			return nil, fmt.Errorf("files %s and %s both map to table %q; rename one input file", previous, file, tableName)
		}
		tableSources[tableName] = file
		jobs = append(jobs, loadJob{file: file, tableName: tableName})
	}
	return jobs, nil
}

func expandInputPath(path string) ([]string, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, nil
	}

	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", path, err)
	}

	if !info.IsDir() {
		if !isSupportedFile(path) {
			return nil, fmt.Errorf("unsupported file format: %s", path)
		}
		return []string{path}, nil
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, fmt.Errorf("read dir %s: %w", path, err)
	}

	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		candidate := filepath.Join(path, entry.Name())
		if isSupportedFile(candidate) {
			files = append(files, candidate)
		}
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no supported files found in directory %s", path)
	}
	return files, nil
}

func isSupportedFile(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".csv", ".tsv", ".txt", ".json", ".jsonl", ".ndjson", ".bson":
		return true
	default:
		return false
	}
}

func (r *Runner) loadFile(filename, tableName string) error {
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	ctx := context.Background()
	ext := strings.ToLower(filepath.Ext(filename))

	if r.config.FuzzyImport && ext != ".bson" {
		opts := &tinysql.FuzzyImportOptions{
			ImportOptions: &tinysql.ImportOptions{
				CreateTable:   true,
				Truncate:      false,
				HeaderMode:    "auto",
				TypeInference: true,
				TableName:     tableName,
			},
			SkipInvalidRows:    true,
			TrimWhitespace:     true,
			FixQuotes:          true,
			CoerceTypes:        true,
			AllowMixedTypes:    true,
			MaxSkippedRows:     100,
			FuzzyJSON:          true,
			RemoveInvalidChars: true,
			AutoFixDelimiters:  true,
		}
		if len(r.config.DelimiterCandidates) > 0 {
			opts.DelimiterCandidates = append([]rune(nil), r.config.DelimiterCandidates...)
		}

		var result *tinysql.ImportResult
		switch ext {
		case ".csv", ".tsv", ".txt":
			result, err = tinysql.FuzzyImportCSV(ctx, r.db, r.tenant, tableName, file, opts)
		case ".json", ".jsonl", ".ndjson":
			result, err = tinysql.FuzzyImportJSON(ctx, r.db, r.tenant, tableName, file, opts)
		default:
			return fmt.Errorf("unsupported file format %s (supported: .csv, .tsv, .txt, .json, .jsonl, .ndjson, .bson)", ext)
		}
		if err != nil {
			return err
		}

		if r.config.Verbose {
			if len(result.Errors) > 0 {
				fmt.Fprintf(os.Stderr, "  Warnings for %s:\n", filename)
				for i, msg := range result.Errors {
					if i >= 5 {
						fmt.Fprintf(os.Stderr, "  ... and %d more warnings\n", len(result.Errors)-5)
						break
					}
					fmt.Fprintf(os.Stderr, "  - %s\n", msg)
				}
			}
			fmt.Fprintf(os.Stderr, "  Imported %d rows, skipped %d rows\n", result.RowsInserted, result.RowsSkipped)
		}
		r.recordLoadedTable(filename, tableName)
		return nil
	}

	opts := &tinysql.ImportOptions{
		CreateTable:   true,
		Truncate:      false,
		HeaderMode:    "auto",
		TypeInference: true,
		TableName:     tableName,
	}
	if len(r.config.DelimiterCandidates) > 0 {
		opts.DelimiterCandidates = append([]rune(nil), r.config.DelimiterCandidates...)
	}

	var result *tinysql.ImportResult
	switch ext {
	case ".csv", ".tsv", ".txt":
		result, err = tinysql.ImportCSV(ctx, r.db, r.tenant, tableName, file, opts)
	case ".bson":
		result, err = tinysql.ImportBSON(ctx, r.db, r.tenant, tableName, file, opts)
	case ".json", ".jsonl", ".ndjson":
		result, err = tinysql.ImportJSON(ctx, r.db, r.tenant, tableName, file, opts)
	default:
		return fmt.Errorf("unsupported file format %s (supported: .csv, .tsv, .txt, .json, .jsonl, .ndjson, .bson)", ext)
	}
	if err != nil {
		return err
	}
	if r.config.Verbose {
		fmt.Fprintf(os.Stderr, "  Imported %d rows\n", result.RowsInserted)
	}
	r.recordLoadedTable(filename, tableName)
	return nil
}

func (r *Runner) recordLoadedTable(filename, tableName string) {
	r.loadedTablesMu.Lock()
	r.loadedTables[filename] = tableName
	r.loadedTablesMu.Unlock()
}

func runInteractiveMode(config Config) {
	runner := newRunner(config)

	fmt.Println("╔════════════════════════════════════════════════════════════════╗")
	fmt.Println("║  tinySQL query_files - Interactive Mode                       ║")
	fmt.Println("╚════════════════════════════════════════════════════════════════╝")
	fmt.Println()
	fmt.Println("Type 'help' for commands, 'exit' to quit")
	fmt.Println()

	if len(config.Files) > 0 {
		if err := runner.loadInputs(config.Files, config.TableName); err != nil {
			fmt.Printf("⚠ Warning: %v\n", err)
		}
		fmt.Println()
	}

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	for {
		fmt.Print("sql> ")
		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}

		switch strings.ToLower(input) {
		case "exit", "quit", "q":
			fmt.Println("Goodbye!")
			return
		case "help", "h":
			printHelp()
			continue
		case "tables", "show tables", ".tables":
			showTables(runner)
			continue
		case "stats", ".stats":
			showStats(runner)
			continue
		case "clear cache", ".clear":
			runner.clearCache()
			fmt.Println("✓ Cache cleared")
			continue
		}

		if strings.HasPrefix(strings.ToLower(input), "load ") {
			path := strings.TrimSpace(strings.TrimPrefix(input, "load "))
			if path == "" {
				fmt.Println("✗ Usage: load <file-or-directory>")
				continue
			}
			if err := runner.loadInputs([]string{path}, ""); err != nil {
				fmt.Printf("✗ Error: %v\n", err)
			} else {
				fmt.Println("✓ Load complete")
			}
			continue
		}

		result, duration, err := runner.executeSQL(input)
		if err != nil {
			fmt.Printf("✗ %v\n", err)
			continue
		}

		if result != nil {
			if err := outputResults(result, config.Output); err != nil {
				fmt.Printf("✗ Output error: %v\n", err)
				continue
			}
			fmt.Printf("\n(%d rows in %v)\n\n", len(result.Rows), duration)
		} else {
			fmt.Printf("✓ OK (%v)\n\n", duration)
		}
	}

	if err := scanner.Err(); err != nil {
		fmt.Printf("✗ Input error: %v\n", err)
	}
}

func (r *Runner) clearCache() {
	if r.queryCache != nil {
		r.queryCache.Clear()
	}
}

func showStats(r *Runner) {
	r.loadedTablesMu.RLock()
	tCount := len(r.loadedTables)
	r.loadedTablesMu.RUnlock()

	cacheSize := 0
	cacheMax := 0
	if r.queryCache != nil {
		cacheSize = r.queryCache.Size()
		stats := r.queryCache.Stats()
		if v, ok := stats["maxSize"].(int); ok {
			cacheMax = v
		}
	}

	fmt.Println("╔════════════════════════════════════════════════════════════════╗")
	fmt.Println("║  Runtime Statistics                                            ║")
	fmt.Println("╠════════════════════════════════════════════════════════════════╣")
	fmt.Printf("║  Loaded tables:  %-45d ║\n", tCount)
	fmt.Printf("║  Query cache size: %-42d ║\n", cacheSize)
	fmt.Printf("║  Query cache max:  %-42d ║\n", cacheMax)
	fmt.Println("╚════════════════════════════════════════════════════════════════╝")
}

func showTables(r *Runner) {
	r.loadedTablesMu.RLock()
	defer r.loadedTablesMu.RUnlock()

	if len(r.loadedTables) == 0 {
		fmt.Println("No tables loaded")
		return
	}

	keys := make([]string, 0, len(r.loadedTables))
	for filename := range r.loadedTables {
		keys = append(keys, filename)
	}
	sort.Strings(keys)

	fmt.Println("╔════════════════════════════════════════════════════════════════╗")
	fmt.Println("║  Loaded Tables                                                 ║")
	fmt.Println("╠════════════════════════════════════════════════════════════════╣")
	for _, filename := range keys {
		tableName := r.loadedTables[filename]
		fmt.Printf("║  %-30s → %-30s ║\n", filepath.Base(filename), tableName)
	}
	fmt.Println("╚════════════════════════════════════════════════════════════════╝")
}

func outputResults(result *tinysql.ResultSet, format string) error {
	switch format {
	case "bson":
		return exporter.ExportBSON(os.Stdout, result, exporter.Options{})
	case "json":
		return outputJSON(result)
	case "csv":
		return outputCSV(result)
	default:
		outputTable(result)
		return nil
	}
}

func outputTable(result *tinysql.ResultSet) {
	if len(result.Rows) == 0 {
		fmt.Println("No results")
		return
	}
	cols, rows := resultutil.ResultSetToStringMatrix(result)

	widths := make([]int, len(cols))
	for i, col := range cols {
		widths[i] = len(col)
	}

	for _, row := range rows {
		for i, value := range row {
			if len(value) > widths[i] {
				widths[i] = len(value)
			}
		}
	}

	for i := range widths {
		if widths[i] > 50 {
			widths[i] = 50
		}
	}

	for i, col := range cols {
		if len(col) > widths[i] && widths[i] > 3 {
			col = col[:widths[i]-3] + "..."
		}
		fmt.Printf("%-*s  ", widths[i], col)
	}
	fmt.Println()

	for i := range cols {
		fmt.Print(strings.Repeat("─", widths[i]) + "  ")
	}
	fmt.Println()

	for _, row := range rows {
		for i, value := range row {
			if len(value) > widths[i] && widths[i] > 3 {
				value = value[:widths[i]-3] + "..."
			}
			fmt.Printf("%-*s  ", widths[i], value)
		}
		fmt.Println()
	}
}

func outputJSON(result *tinysql.ResultSet) error {
	return exporter.ExportJSON(os.Stdout, result, exporter.Options{PrettyJSON: true})
}

func outputCSV(result *tinysql.ResultSet) error {
	return exporter.ExportCSV(os.Stdout, result, exporter.Options{})
}

func printHelp() {
	fmt.Print(`
╔════════════════════════════════════════════════════════════════╗
║  Available Commands                                            ║
╠════════════════════════════════════════════════════════════════╣
║  help, h                   - Show this help                    ║
║  exit, quit, q             - Exit the program                  ║
║  tables, show tables       - Show loaded tables                ║
║  stats                     - Show cache/runtime statistics     ║
║  clear cache               - Clear query cache                 ║
║  load <file-or-dir>        - Load file(s) into tables          ║
╚════════════════════════════════════════════════════════════════╝
`)
}

func getTableNameFromFile(filename string) string {
	base := filepath.Base(filename)
	ext := filepath.Ext(base)
	name := sanitizeTableName(strings.TrimSuffix(base, ext))
	if name == "" {
		return "table"
	}
	return name
}

func sanitizeTableName(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	name = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, name)
	name = strings.Trim(name, "_")
	if name == "" {
		return ""
	}
	if name[0] >= '0' && name[0] <= '9' {
		name = "t_" + name
	}
	return strings.ToLower(name)
}
