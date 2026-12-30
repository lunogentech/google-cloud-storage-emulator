// Command report turns the logs of the client matrix into a verdict, into one
// JUnit XML file per suite and into the Markdown files RESULTS.md,
// LIMITATIONS.md and SURFACE.md.
package main

import (
	"bufio"
	"cmp"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"html"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const dir = "test/matrix"

type feature struct{ ID, Area, Title, Expect string }

type result struct {
	Feature, Status, Reason, Note string
	MS                            float64 // duration, optional
}

type suite struct {
	name    string
	sdk     struct{ Name, Version string }
	results map[string]result
	surface []string
	missed  []string // surface never mentioned in the sources
	ignored int
	errs    []string
}

func main() {
	logs := flag.String("logs", "", "directory with one <suite>.log per suite")
	write := flag.Bool("write", false, "rewrite the Markdown files")
	summary := flag.String("summary", "", "write a Markdown summary to this file")
	fixture := flag.String("fixture", "", "write a throw-away service account to this file and exit")
	flag.Parse()
	if *fixture != "" {
		check(writeFixture(*fixture))
		return
	}
	ok, err := run(*logs, *write, *summary)
	check(err)
	if !ok {
		os.Exit(1)
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

func writeFixture(path string) error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	data, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "matrix-project", "private_key_id": "0000",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"client_email": "matrix@matrix-project.iam.gserviceaccount.com", "client_id": "1",
		"auth_uri": "http://gcs:4443/_emulator/token", "token_uri": "http://gcs:4443/_emulator/token",
	})
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func run(logs string, write bool, summary string) (bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, "features.json"))
	if err != nil {
		return false, err
	}
	var features []feature
	if err := json.Unmarshal(data, &features); err != nil {
		return false, err
	}
	files, err := filepath.Glob(filepath.Join(logs, "*.log"))
	if err != nil {
		return false, err
	}
	var suites []*suite
	for _, f := range files {
		name := strings.TrimSuffix(filepath.Base(f), ".log")
		if name == "emulator" || strings.HasPrefix(name, "emulator-") {
			continue
		}
		s, err := load(f, name, features)
		if err != nil {
			return false, err
		}
		suites = append(suites, s)
	}
	ok := len(suites) > 0
	for _, s := range suites {
		n := s.count()
		fmt.Printf("%-14s %3d pass  %3d fail  %3d n/a  %3d blocked  surface %d/%d  (%s %s)\n", s.name, n["pass"], n["fail"], n["na"], n["blocked"],
			len(s.surface)-len(s.missed), len(s.surface), s.sdk.Name, s.sdk.Version)
		for _, f := range features {
			if r := s.results[f.ID]; r.Status == "fail" {
				fmt.Printf("  FAIL %s: %s\n", f.ID, r.Reason)
				ok = false
			}
		}
		for _, e := range s.errs {
			fmt.Printf("  ERROR %s\n", e)
			ok = false
		}
	}
	for _, s := range suites {
		if err := os.WriteFile(filepath.Join(logs, s.name+".xml"), junitXML(features, s), 0o644); err != nil {
			return false, err
		}
	}
	if summary != "" {
		if err := os.WriteFile(summary, []byte(summaryMD(features, suites)), 0o644); err != nil {
			return false, err
		}
	}
	if write {
		for name, text := range map[string]string{"RESULTS.md": resultsMD(features, suites), "LIMITATIONS.md": limitationsMD(features, suites), "SURFACE.md": surfaceMD(suites)} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
				return false, err
			}
		}
	}
	return ok, nil
}

func (s *suite) count() map[string]int {
	n := map[string]int{}
	for _, r := range s.results {
		n[r.Status]++
	}
	return n
}

var blockedRE = regexp.MustCompile(`^(grpc|client|infra): .`)

func load(path, name string, features []feature) (*suite, error) {
	s := &suite{name: name, results: map[string]result{}}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	known := map[string]bool{}
	for _, x := range features {
		known[x.ID] = true
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		kind, rest, _ := strings.Cut(sc.Text(), " ")
		switch kind {
		case "@sdk":
			if err := json.Unmarshal([]byte(rest), &s.sdk); err != nil {
				s.errs = append(s.errs, "bad @sdk line: "+rest)
			}
		case "@surface":
			s.surface = append(s.surface, strings.TrimSpace(rest))
		case "@crash":
			s.errs = append(s.errs, "suite crashed ("+rest+"), see "+strings.TrimSuffix(path, ".log")+".err")
		case "@matrix":
			var r result
			if err := json.Unmarshal([]byte(rest), &r); err != nil {
				s.errs = append(s.errs, "bad @matrix line: "+rest)
				continue
			}
			_, dup := s.results[r.Feature]
			switch {
			case !known[r.Feature]:
				s.errs = append(s.errs, "unknown feature "+r.Feature)
			case dup:
				s.errs = append(s.errs, "duplicate result for "+r.Feature)
			case !slices.Contains([]string{"pass", "fail", "na", "blocked"}, r.Status):
				s.errs = append(s.errs, "bad status for "+r.Feature)
			case r.Status == "na" && r.Reason == "", r.Status == "blocked" && !blockedRE.MatchString(r.Reason):
				s.errs = append(s.errs, r.Feature+": "+r.Status+" needs a proper reason")
			}
			r.Reason, r.Note = oneLine(r.Reason), oneLine(r.Note)
			s.results[r.Feature] = r
		}
	}
	var missing []string
	for _, x := range features {
		if _, ok := s.results[x.ID]; !ok {
			missing = append(missing, x.ID)
		}
	}
	if n := len(missing); n > 10 {
		s.errs = append(s.errs, fmt.Sprintf("no result for %d features, the first is %s", n, missing[0]))
	} else if n > 0 {
		s.errs = append(s.errs, "no result for "+strings.Join(missing, ", "))
	}
	if s.sdk.Version == "" {
		s.errs = append(s.errs, "no @sdk line")
	}
	if len(s.surface) == 0 {
		s.errs = append(s.errs, "no @surface lines")
	}
	return s, cmp.Or(sc.Err(), s.compareSurface())
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 300 {
		s = string(r[:300]) + "…"
	}
	return s
}

func (s *suite) compareSurface() error {
	lang, _, _ := strings.Cut(s.name, "@")
	lang = strings.TrimSuffix(lang, "-grpc") // the same sources, run over gRPC
	var src strings.Builder
	var ignore []*regexp.Regexp
	err := filepath.WalkDir(filepath.Join(dir, lang), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if d.Name() != "surface-ignore.txt" {
			src.Write(data)
			return nil
		}
		for _, line := range strings.Split(string(data), "\n") {
			if line = strings.TrimSpace(line); line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			pat, reason, _ := strings.Cut(line, " # ")
			re, err := regexp.Compile("^(?:" + strings.TrimSpace(pat) + ")$")
			if err != nil || reason == "" {
				s.errs = append(s.errs, "surface-ignore.txt: needs '<regexp> # <reason>': "+line)
				continue
			}
			ignore = append(ignore, re)
		}
		return nil
	})
	if err != nil {
		return err
	}
	words := map[string]bool{}
	for _, w := range regexp.MustCompile(`[\p{L}_][\p{L}\p{N}_]*[?!]?`).FindAllString(src.String(), -1) {
		words[w] = true
		words[strings.TrimRight(w, "?!")] = true
	}
	slices.Sort(s.surface)
	s.surface = slices.Compact(s.surface)
	s.surface = slices.DeleteFunc(s.surface, func(m string) bool {
		skip := slices.ContainsFunc(ignore, func(re *regexp.Regexp) bool { return re.MatchString(m) })
		if skip {
			s.ignored++
		}
		return skip
	})
	for _, m := range s.surface {
		if last := m[strings.LastIndexAny(m, ".:#")+1:]; !words[last] && !words[strings.TrimRight(last, "=?!")] {
			s.missed = append(s.missed, m)
		}
	}
	return nil
}

const generated = "<!-- Generated by test/matrix/run.sh. Do not edit. -->\n\n"

func resultsMD(features []feature, suites []*suite) string {
	return "# Client matrix\n\n" + generated +
		"✅ works · ❌ fails · ➖ the library has no such API · 🚫 cannot work here, see [LIMITATIONS.md](LIMITATIONS.md) · ✅* partly, see the notes there\n\n" +
		totalsMD(suites) + matrixMD(features, suites)
}

// matrixMD has every feature for the latest versions, and for the older ones what differs from them.
func matrixMD(features []feature, suites []*suite) string {
	latest, older := map[string]*suite{}, []*suite{}
	var columns []*suite
	for _, s := range suites {
		if strings.Contains(s.name, "@") {
			older = append(older, s)
		} else {
			latest[s.name] = s
			columns = append(columns, s)
		}
	}
	older = slices.DeleteFunc(older, func(s *suite) bool { // nothing to compare with
		name, _, _ := strings.Cut(s.name, "@")
		return latest[name] == nil
	})
	var b strings.Builder
	b.WriteString(tablesMD(features, columns))
	if len(older) == 0 {
		return b.String()
	}
	b.WriteString("\n## Older major versions\n\nGoogle still supports these, see [older.txt](older.txt). Only features with a result other than that of the latest version are listed.\n")
	for _, s := range older {
		name, _, _ := strings.Cut(s.name, "@")
		l := latest[name]
		fmt.Fprintf(&b, "\n### %s\n\n", s.name)
		rows := 0
		for _, f := range features {
			if was, is := mark(l.results[f.ID]), mark(s.results[f.ID]); was != is {
				if rows++; rows == 1 {
					fmt.Fprintf(&b, "| Feature | %s | %s |\n|---|:-:|:-:|\n", l.sdk.Version, s.sdk.Version)
				}
				fmt.Fprintf(&b, "| %s: %s | %s | %s |\n", f.Area, f.Title, was, is)
			}
		}
		if rows == 0 {
			b.WriteString("No differences.\n")
		}
	}
	return b.String()
}

func mark(r result) string {
	icon := map[string]string{"pass": "✅", "fail": "❌", "na": "➖", "blocked": "🚫", "": "?"}[r.Status]
	if r.Status == "pass" && r.Note != "" {
		icon += "*"
	}
	return icon
}

// summaryMD is a self-contained page for a CI run: totals, what went wrong and,
// for several suites, the whole matrix.
func summaryMD(features []feature, suites []*suite) string {
	var b strings.Builder
	b.WriteString("## Client matrix\n\n" + totalsMD(suites))
	for _, s := range suites {
		var lines []string
		for _, f := range features {
			if r := s.results[f.ID]; r.Status == "fail" {
				lines = append(lines, "`"+f.ID+"` "+html.EscapeString(r.Reason))
			}
		}
		for _, e := range s.errs {
			lines = append(lines, html.EscapeString(e))
		}
		if len(lines) > 0 {
			b.WriteString("\n### ❌ " + s.name + "\n\n- " + strings.Join(lines, "\n- ") + "\n")
		}
	}
	if len(suites) > 1 {
		b.WriteString("\n✅ works · ❌ fails · ➖ no such API in the library · 🚫 cannot work here · ✅* partly\n" + matrixMD(features, suites))
	}
	return b.String()
}

func totalsMD(suites []*suite) string {
	var b strings.Builder
	b.WriteString("| Suite | Library | Version | ✅ | ❌ | ➖ | 🚫 | Public methods used |\n|---|---|---|---|---|---|---|---|\n")
	for _, s := range suites {
		n := s.count()
		fmt.Fprintf(&b, "| %s | %s | %s | %d | %d | %d | %d | %d of %d |\n", s.name, s.sdk.Name, s.sdk.Version, n["pass"], n["fail"], n["na"], n["blocked"], len(s.surface)-len(s.missed), len(s.surface))
	}
	return b.String()
}

func tablesMD(features []feature, suites []*suite) string {
	var b strings.Builder
	area := ""
	for _, f := range features {
		if f.Area != area {
			area = f.Area
			b.WriteString("\n## " + area + "\n\n| Feature |")
			for _, s := range suites {
				b.WriteString(" " + s.name + " |")
			}
			b.WriteString("\n|---|" + strings.Repeat(":-:|", len(suites)) + "\n")
		}
		fmt.Fprintf(&b, "| %s |", f.Title)
		for _, s := range suites {
			b.WriteString(" " + mark(s.results[f.ID]) + " |")
		}
		b.WriteString("\n")
	}
	return b.String()
}

func limitationsMD(features []feature, suites []*suite) string {
	var b strings.Builder
	b.WriteString("# What the matrix cannot cover\n\n" + generated)
	section := func(title string, pick func(result) (string, bool)) {
		b.WriteString("## " + title + "\n\n")
		type key struct{ feature, text string }
		langs := map[key][]string{}
		var order []key
		for _, f := range features {
			for _, s := range suites {
				if text, ok := pick(s.results[f.ID]); ok {
					k := key{f.ID, text}
					if langs[k] == nil {
						order = append(order, k)
					}
					langs[k] = append(langs[k], s.name)
				}
			}
		}
		if len(order) == 0 {
			b.WriteString("None.\n\n")
			return
		}
		b.WriteString("| Feature | Suites | Why |\n|---|---|---|\n")
		for _, k := range order {
			fmt.Fprintf(&b, "| `%s` | %s | %s |\n", k.feature, strings.Join(langs[k], ", "), strings.ReplaceAll(k.text, "|", "\\|"))
		}
		b.WriteString("\n")
	}
	for _, c := range [][2]string{{"grpc", "Only available over gRPC"}, {"client", "Prevented by the client library"}, {"infra", "Needs real Google infrastructure"}} {
		section(c[1], func(r result) (string, bool) {
			text, ok := strings.CutPrefix(r.Reason, c[0]+": ")
			return text, ok && r.Status == "blocked"
		})
	}
	section("Tested in part", func(r result) (string, bool) { return r.Note, r.Status == "pass" && r.Note != "" })
	section("No such API in the library", func(r result) (string, bool) { return r.Reason, r.Status == "na" })
	return b.String()
}

func surfaceMD(suites []*suite) string {
	var b strings.Builder
	b.WriteString("# Public methods no test mentions\n\n" + generated)
	b.WriteString("Found by name in the suite's sources, so this is an indication, not a proof of coverage.\nExclusions with their reasons are in each suite's `surface-ignore.txt`.\n")
	for _, s := range suites {
		fmt.Fprintf(&b, "\n## %s\n\n%d of %d methods used, %d excluded.\n\n", s.name, len(s.surface)-len(s.missed), len(s.surface), s.ignored)
		for _, m := range s.missed {
			b.WriteString("- `" + m + "`\n")
		}
	}
	return b.String()
}
