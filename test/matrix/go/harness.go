package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// result is one @matrix line, see ../PROTOCOL.md.
type result struct {
	Feature string  `json:"feature"`
	Status  string  `json:"status"`
	Reason  string  `json:"reason,omitempty"`
	Note    string  `json:"note,omitempty"`
	MS      float64 `json:"ms,omitempty"`
}

type test struct {
	result
	fn func(context.Context)
}

var tests []test

// feature registers a test. A failed assertion panics, the harness turns it into a fail.
func feature(id string, fn func(context.Context), note ...string) {
	tests = append(tests, test{result{Feature: id, Status: "pass", Note: strings.Join(note, "; ")}, fn})
}

// na declares that the SDK has no public API for the feature.
func na(id, reason string) {
	tests = append(tests, test{result{Feature: id, Status: "na", Reason: reason}, nil})
}

// overHTTP registers a test for the HTTP transport, with the reason why gRPC has no such feature.
func overHTTP(reason, id string, fn func(context.Context), note ...string) {
	if overGRPC {
		na(id, reason)
		return
	}
	feature(id, fn, note...)
}

// overGRPCOnly registers a test for the gRPC transport.
func overGRPCOnly(id string, fn func(context.Context), note ...string) {
	if !overGRPC {
		na(id, "gRPC only, see go-grpc")
		return
	}
	feature(id, fn, note...)
}

// blocked declares that the feature exists but cannot work with an emulator.
func blocked(id, reason string) {
	tests = append(tests, test{result{Feature: id, Status: "blocked", Reason: reason}, nil})
}

var out sync.Mutex

func emit(kind string, v any) {
	s, ok := v.(string)
	if !ok {
		b, _ := json.Marshal(v)
		s = string(b)
	}
	out.Lock()
	defer out.Unlock()
	fmt.Printf("@%s %s\n", kind, s)
}

func (t test) run() result {
	if t.fn == nil {
		return t.result
	}
	// The SDK retries without a limit, so every test gets a deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start, done := time.Now(), make(chan error, 1)
	go func() { done <- try(func() { t.fn(ctx) }) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(25 * time.Second):
		err = errors.New("timeout")
	}
	res := t.result
	if err != nil {
		res = result{Feature: t.Feature, Status: "fail", Reason: err.Error()}
	}
	res.MS = float64(time.Since(start).Microseconds()) / 1000
	return res
}

func runAll() {
	queue := make(chan test)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for t := range queue {
				emit("matrix", t.run())
			}
		})
	}
	for _, t := range tests {
		queue <- t
	}
	close(queue)
	wg.Wait()
}

// try runs fn and returns its panic as an error.
func try(fn func()) (err error) {
	defer func() {
		if p := recover(); p != nil {
			fmt.Fprintf(os.Stderr, "%v\n%s\n", p, debug.Stack())
			var ok bool
			if err, ok = p.(error); !ok {
				err = fmt.Errorf("%v", p)
			}
		}
	}()
	fn()
	return nil
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func must[T any](v T, err error) T {
	check(err)
	return v
}

func eq[T any](got, want T) {
	if !reflect.DeepEqual(got, want) {
		panic(fmt.Errorf("got %+v, want %+v", got, want))
	}
}

func assert(ok bool, format string, args ...any) {
	if !ok {
		panic(fmt.Errorf(format, args...))
	}
}

// The gRPC codes for an HTTP status.
var codesFor = map[int][]codes.Code{304: {codes.Aborted}, 400: {codes.InvalidArgument}, 403: {codes.PermissionDenied}, 404: {codes.NotFound},
	409: {codes.AlreadyExists, codes.FailedPrecondition}, 412: {codes.FailedPrecondition}, 416: {codes.OutOfRange}, 503: {codes.Unavailable}}

// fails asserts that err is an API error with the given HTTP status, or the gRPC code for it.
func fails(err error, code int) *googleapi.Error {
	if overGRPC {
		assert(err != nil && slices.Contains(codesFor[code], status.Code(errors.Unwrap(err))) || slices.Contains(codesFor[code], status.Code(err)), "want gRPC %v, got %v", codesFor[code], err)
		return nil
	}
	var e *googleapi.Error
	assert(errors.As(err, &e) && e.Code == code, "want HTTP %d, got %v", code, err)
	return e
}

func is(err, target error) {
	assert(errors.Is(err, target), "want %q, got %v", target, err)
}
