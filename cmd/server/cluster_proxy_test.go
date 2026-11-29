package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	protocol "github.com/SimonWaldherr/tinySQL/cmd/server/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The Compose integration job sets the address after starting the public proxy.
// Every call uses the same client connection to exercise routing per HTTP/2 stream.
func TestClusterGRPCProxy(t *testing.T) {
	address := os.Getenv("TINYSQL_CLUSTER_GRPC_ADDR")
	if address == "" {
		t.Skip("set TINYSQL_CLUSTER_GRPC_ADDR to test a running cluster proxy")
	}
	token := os.Getenv("TINYSQL_AUTH_TOKEN")
	if token == "" {
		t.Fatal("TINYSQL_AUTH_TOKEN is required")
	}
	replicas := strings.Fields(os.Getenv("TINYSQL_CLUSTER_READ_BACKENDS"))
	if len(replicas) == 0 {
		replicas = []string{"replica1", "replica2"}
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := protocol.NewTinySQLClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	primary := metadata.AppendToOutgoingContext(ctx, "x-tinysql-consistency", "primary")

	query := func(parent context.Context, sql string) (*protocol.QueryResponse, string, error) {
		call, cancel := context.WithTimeout(parent, 3*time.Second)
		defer cancel()
		var header metadata.MD
		result, err := client.Query(call, &protocol.QueryRequest{Sql: sql}, grpc.Header(&header))
		return result, clusterProxyBackend(header), err
	}
	for {
		result, backend, err := query(primary, "SELECT 1")
		if err == nil && result.GetError() == "" && backend == "primary" {
			break
		}
		waitForProxyRead(t, ctx, "primary readiness")
	}

	table := "cluster_grpc_" + strings.ToLower(rand.Text())
	exec := func(parent context.Context, sql string) {
		t.Helper()
		call, cancel := context.WithTimeout(parent, 5*time.Second)
		defer cancel()
		var header metadata.MD
		result, err := client.Exec(call, &protocol.ExecRequest{Sql: sql}, grpc.Header(&header))
		if err != nil || !result.GetSuccess() || clusterProxyBackend(header) != "primary" {
			t.Fatalf("Exec route or result for %q: %v, %v, %v", sql, header, result, err)
		}
	}
	exec(ctx, "CREATE TABLE "+table+" (label TEXT)")
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		exec(cleanup, "DROP TABLE IF EXISTS "+table)
	})
	exec(ctx, "INSERT INTO "+table+" VALUES ('cluster')")
	sql := "SELECT label FROM " + table
	if result, backend, err := query(primary, sql); err != nil || backend != "primary" || !clusterProxyHasRow(result) {
		t.Fatalf("forced primary read: %s, %v, %v", backend, result, err)
	}

	seen := make(map[string]bool, len(replicas))
	for len(seen) < len(replicas) {
		result, backend, err := query(ctx, sql)
		if err == nil && clusterProxyHasRow(result) && slices.Contains(replicas, backend) {
			seen[backend] = true
		}
		if len(seen) < len(replicas) {
			waitForProxyRead(t, ctx, "reads on "+strings.Join(replicas, ", "))
		}
	}

	// The readiness probe needs time to remove a stopped replica. The
	// test can retry this independent read, while the proxy retries no RPC.
	for {
		backend, err := clusterProxyStream(ctx, client, sql)
		if err == nil && slices.Contains(replicas, backend) {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("QueryStream route: backend=%q, err=%v", backend, err)
		}
		waitForProxyRead(t, ctx, "stream on "+strings.Join(replicas, ", "))
	}

	_, err = client.GetChangesSince(primary, &protocol.GetChangesSinceRequest{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("public proxy allowed a replication RPC or returned an unexpected status: %v", err)
	}
}

func clusterProxyStream(ctx context.Context, client protocol.TinySQLClient, sql string) (string, error) {
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stream, err := client.QueryStream(call, &protocol.QueryRequest{Sql: sql})
	if err != nil {
		return "", err
	}
	header, err := stream.Header()
	if err != nil {
		return "", err
	}
	backend := clusterProxyBackend(header)
	gotRow := false
	for {
		event, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if !gotRow {
				return backend, errors.New("QueryStream did not return the replicated row")
			}
			return backend, nil
		}
		if err != nil {
			return backend, err
		}
		if event.GetError() != "" {
			return backend, fmt.Errorf("QueryStream: %s", event.GetError())
		}
		gotRow = gotRow || clusterProxyRowMatches(event.GetRowJson())
	}
}

func clusterProxyBackend(header metadata.MD) string {
	if values := header.Get("x-tinysql-backend"); len(values) == 1 {
		return values[0]
	}
	return ""
}

func clusterProxyHasRow(resp *protocol.QueryResponse) bool {
	return resp.GetError() == "" && len(resp.GetRowsJson()) == 1 && clusterProxyRowMatches(resp.GetRowsJson()[0])
}

func clusterProxyRowMatches(raw []byte) bool {
	var row struct {
		Label string `json:"label"`
	}
	return json.Unmarshal(raw, &row) == nil && row.Label == "cluster"
}

func waitForProxyRead(t *testing.T, ctx context.Context, condition string) {
	t.Helper()
	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", condition, ctx.Err())
	case <-timer.C:
	}
}
