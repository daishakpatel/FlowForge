package main

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/daishakpatel/flowforge/internal/config"
)

// programs maps each config struct to the commands that load it (config.Load[T] in cmd/).
var programs = []struct {
	cfg   any
	names []string
}{
	{config.API{}, []string{"api"}},
	{config.Scheduler{}, []string{"scheduler"}},
	{config.Worker{}, []string{"worker"}},
	{config.Raft{}, []string{"raft"}},
	{config.Processor{}, []string{"processor"}},
	{config.Producer{}, []string{"producer"}},
	{config.Migrate{}, []string{"migrate"}},
	{config.Kafka{}, []string{"scheduler", "eventtail"}},
	{config.Replay{}, []string{"flowforgectl replay"}},
}

type envVar struct {
	name, def, rules string
	hasDef, secret   bool
	readBy           []string
}

// configTable is one row per variable, in name order, with the commands that read it.
func configTable() (string, error) {
	vars := map[string]*envVar{}
	for _, p := range programs {
		for _, v := range collect(reflect.TypeOf(p.cfg)) {
			if vars[v.name] == nil {
				vars[v.name] = &v
			}
			for _, n := range p.names {
				if !slices.Contains(vars[v.name].readBy, n) {
					vars[v.name].readBy = append(vars[v.name].readBy, n)
				}
			}
		}
	}
	names := make([]string, 0, len(vars))
	for n := range vars {
		names = append(names, n)
	}
	slices.Sort(names)

	var b strings.Builder
	b.WriteString("| Variable | Default | Rule | Read by |\n|---|---|---|---|\n")
	for _, n := range names {
		v := vars[n]
		def := "—"
		switch {
		case v.hasDef && v.def == "":
			def = "empty"
		case v.hasDef && v.secret:
			def = "dev value (secret)"
		case v.hasDef:
			def = "`" + v.def + "`"
		}
		rules := "—"
		if v.rules != "" {
			rules = "`" + v.rules + "`"
		}
		slices.Sort(v.readBy)
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s |\n", n, def, strings.ReplaceAll(rules, "|", `\|`), strings.Join(v.readBy, ", "))
	}
	return b.String(), nil
}

// collect mirrors internal/config's loader: fields with an env tag, and struct fields without
// one (embedded or nested) searched recursively.
func collect(t reflect.Type) []envVar {
	var out []envVar
	for i := range t.NumField() {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		env, ok := sf.Tag.Lookup("env")
		if !ok {
			if sf.Type.Kind() == reflect.Struct {
				out = append(out, collect(sf.Type)...)
			}
			continue
		}
		def, hasDef := sf.Tag.Lookup("default")
		out = append(out, envVar{name: env, def: def, hasDef: hasDef, rules: sf.Tag.Get("validate"),
			secret: sf.Type == reflect.TypeFor[config.Secret]()})
	}
	return out
}
