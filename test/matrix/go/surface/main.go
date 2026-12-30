// Command surface lists the exported functions and methods of the packages under test.
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
)

const sdk = "cloud.google.com/go/"

func main() {
	for _, pkg := range []string{"storage", "storage/control/apiv2", "storage/transfermanager", "storage/dataflux", "storage/experimental", "iam"} {
		dir, err := exec.Command("go", "list", "-f", "{{.Dir}}", sdk+pkg).Output()
		if err != nil {
			fmt.Fprintln(os.Stderr, pkg, err)
			os.Exit(1)
		}
		files, _ := filepath.Glob(filepath.Join(strings.TrimSpace(string(dir)), "*.go"))
		for _, name := range files {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			for _, d := range file.Decls {
				f, ok := d.(*ast.FuncDecl)
				if !ok || !f.Name.IsExported() {
					continue
				}
				owner := path.Base(pkg)
				if f.Recv != nil {
					t := f.Recv.List[0].Type
					if star, ok := t.(*ast.StarExpr); ok {
						t = star.X
					}
					id, ok := t.(*ast.Ident)
					if !ok || !id.IsExported() {
						continue
					}
					owner = id.Name
				}
				fmt.Printf("%s.%s\n", owner, f.Name.Name)
			}
		}
	}
}
