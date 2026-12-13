package storage

import (
	"fmt"
	"testing"
)

func BenchmarkTableLayout(b *testing.B) {
	for _, width := range []int{8, 128} {
		cols := make([]Column, width)
		for i := range cols {
			cols[i] = Column{Name: fmt.Sprintf("Field%d", i), Type: IntType}
		}
		source := NewTable("measurements", cols, false)
		b.Run(fmt.Sprintf("Metadata/%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cloneTableMeta(source)
			}
		})
		b.Run(fmt.Sprintf("Transaction/%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cloneTableForSharedTx(source)
			}
		})
		b.Run(fmt.Sprintf("Bindings/%d", width), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				source.columnBindings.Store(nil)
				source.ColumnBindings()
			}
		})
		b.Run(fmt.Sprintf("AddColumn/%d", width), func(b *testing.B) {
			rows := make([][]any, 10000)
			for i := range rows {
				rows[i] = make([]any, width)
				rows[i][0] = i
			}
			work := make([][]any, len(rows))
			b.ReportAllocs()
			for b.Loop() {
				table := NewTable("measurements", cols, false)
				copy(work, rows)
				table.Rows = work
				if err := table.AddColumn(Column{Name: "state", Type: IntType}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSchemaEdits(b *testing.B) {
	const width = 128
	cols := make([]Column, width)
	names := make([]string, width)
	for i := range cols {
		cols[i] = Column{Name: fmt.Sprintf("field%d", i), Type: IntType}
		names[i] = fmt.Sprintf("value%d", i)
	}
	b.Run("Add", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			table := NewTable("items", nil, false)
			for _, col := range cols {
				if err := table.AddColumn(col); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("Rename", func(b *testing.B) {
		source := NewTable("items", cols, false)
		b.ReportAllocs()
		for b.Loop() {
			table := cloneTableForSharedTx(source)
			for i, col := range cols {
				if err := table.RenameColumn(col.Name, names[i]); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
