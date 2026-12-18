//go:build tinygo || tinygo.wasm || baremetal

package engine

// Go 1.27's hash/maphash imports internal/runtime/maps, whose ABI TinyGo
// does not implement. Let the regular GROUP BY executor handle text pages.
func executeTextGroupPage(ExecEnv, *simpleAggregatePlan, *simpleSelectPlan, int) (*ResultSet, bool, error) {
	return nil, false, nil
}
