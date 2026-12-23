// Command render-request replays recorded model calls and sends the requests
// it builds to a capture service, to compare them with the ones LobeHub's
// TypeScript runtime builds. It connects to no other host.
//
// Exit codes: 0 every call was sent or is one LobeHub also refuses, 1 a call
// failed or its route is not supported yet, 2 some calls lack inputs.
package main

import (
	"context"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"github.com/lobehub/lobehub-go/internal/offline"
	"github.com/lobehub/lobehub-go/internal/provider"
)

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("render-request", flag.ContinueOnError)
	flags.SetOutput(stderr)
	capture := flags.String("capture", "", "address of the capture service, for example https://127.0.0.1:8443 (required)")
	ca := flags.String("ca", "", "PEM certificate that signs the capture service")
	in := flags.String("in", "-", "input JSONL, - for standard input")
	out := flags.String("out", "-", "output JSONL, - for standard output")
	blobs := flags.String("blobs", "", "blob directory (default: blobs next to the input file)")
	catalog := flags.String("catalog", "", "model catalog from scripts/export-model-catalog.mts (default: the open-source one)")
	version := flags.String("lobehub-version", "", "LobeHub version for lines without a version field")
	pictures := flags.String("pictures", "recorded", "images over the limits: recorded sends the bytes LobeHub sent, own encodes them here and compares")
	concurrency := flags.Int("concurrency", 8, "calls in flight")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 1
	}
	fail := func(err error) int {
		fmt.Fprintln(stderr, "render-request:", err)
		return 1
	}
	if *pictures != "recorded" && *pictures != "own" {
		return fail(errors.New("-pictures is recorded or own"))
	}
	config := offline.Config{Blobs: *blobs, Version: *version, Concurrency: *concurrency, OwnPictures: *pictures == "own"}
	target, err := url.Parse(*capture)
	if err != nil || target.Host == "" || target.Scheme != "https" && target.Scheme != "http" {
		return fail(errors.New("-capture needs the http(s) address of the capture service"))
	}
	config.Capture = target
	if *ca != "" {
		pem, err := os.ReadFile(*ca)
		if err != nil {
			return fail(err)
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return fail(fmt.Errorf("%s holds no certificate", *ca))
		}
	}
	if *catalog != "" {
		text, err := os.ReadFile(*catalog)
		if err != nil {
			return fail(err)
		}
		if config.Catalog, err = provider.ParseCatalog(string(text)); err != nil {
			return fail(fmt.Errorf("%s: %w", *catalog, err))
		}
	}
	if *in != "-" {
		file, err := os.Open(*in)
		if err != nil {
			return fail(err)
		}
		defer file.Close()
		stdin = file
		if config.Blobs == "" {
			config.Blobs = filepath.Join(filepath.Dir(*in), "blobs")
		}
	}
	var output *os.File
	if *out != "-" {
		if output, err = os.Create(*out); err != nil {
			return fail(err)
		}
		stdout = output
	}
	counts, err := offline.Run(context.Background(), config, stdin, stdout)
	if output != nil {
		err = errors.Join(err, output.Close())
	}
	if err != nil {
		return fail(err)
	}
	for _, status := range []string{offline.Sent, offline.Refused, offline.Missing, offline.Unsupported, offline.Failed} {
		fmt.Fprintf(stderr, "%s %d  ", status, counts[status])
	}
	fmt.Fprintln(stderr)
	switch {
	case counts[offline.Failed]+counts[offline.Unsupported] > 0:
		return 1
	case counts[offline.Missing] > 0:
		return 2
	}
	return 0
}
