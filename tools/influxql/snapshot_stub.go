//go:build !native || !cgo

package main

import (
	"context"
	"fmt"
)

func openSnapshot(string) error                      { return fmt.Errorf("-local requires a native cgo build") }
func snapshot(context.Context, string) snapshotQuery { return nil }
