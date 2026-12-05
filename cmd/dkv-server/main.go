// Command dkv-server runs a DistributedKV node.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/M-amir1998/DistributedKV/internal/buildinfo"
)

func main() {
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *version {
		fmt.Println(buildinfo.String("dkv-server"))
		return
	}
	fmt.Fprintln(os.Stderr, "dkv-server: node runtime not implemented yet (see PROJECT_STATUS.md)")
	os.Exit(2)
}
