package pg

import "testing"

func TestSearchPathDefault(t *testing.T) {
	t.Setenv("PG_SEARCH_PATH", "")
	if got := SearchPath(); got != "mes, public" {
		t.Fatalf("SearchPath()=%q want mes, public", got)
	}
}

func TestSearchPathOverride(t *testing.T) {
	t.Setenv("PG_SEARCH_PATH", "custom, public")
	if got := SearchPath(); got != "custom, public" {
		t.Fatalf("SearchPath()=%q", got)
	}
}
