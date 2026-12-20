package iot

import (
	"testing"

	"github.com/iag/machine-telemetry/pg"
)

func TestReadingsTableNameMatchesPgConstant(t *testing.T) {
	if ReadingsTable != pg.ReadingsTableName {
		t.Fatalf("iot.ReadingsTable=%q pg.ReadingsTableName=%q — boot assert would check the wrong name",
			ReadingsTable, pg.ReadingsTableName)
	}
}
