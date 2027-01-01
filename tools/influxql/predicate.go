package main

import (
	"fmt"
	iq "github.com/influxdata/influxql"
	"strings"
)

// Compile conjunctions of tag tests once. InfluxQL treats a missing tag as
// the empty string, while SQL comparisons with NULL normally exclude it.
type tagPredicate struct {
	conditions []string
	tests      []func([]any) bool
}

func (p *tagPredicate) matches(row []any) bool {
	for _, test := range p.tests {
		if !test(row) {
			return false
		}
	}
	return true
}
func (t *table) predicate(expr iq.Expr, metadata bool) (*tagPredicate, bool) {
	p := &tagPredicate{}
	var visit func(iq.Expr) bool
	visit = func(e iq.Expr) bool {
		if paren, ok := e.(*iq.ParenExpr); ok {
			return visit(paren.Expr)
		}
		b, ok := e.(*iq.BinaryExpr)
		if !ok {
			return false
		}
		if b.Op == iq.AND {
			return visit(b.LHS) && visit(b.RHS)
		}
		key, ok := b.LHS.(*iq.VarRef)
		if !ok || !identifier.MatchString(key.Val) {
			return false
		}
		if _, ok = t.tags[key.Val]; !ok {
			return false
		}
		idx := t.cols[key.Val]
		var test func(string) bool
		var value, op string
		switch lit := b.RHS.(type) {
		case *iq.BooleanLiteral:
			// InfluxDB 1.8 ignores boolean literals on string tags in SHOW TAG VALUES.
			// Quoted 'true' and 'false' are actual tag predicates.
			return metadata && b.Op == iq.EQ
		case *iq.StringLiteral:
			if b.Op != iq.EQ && b.Op != iq.NEQ {
				return false
			}
			value = lit.Val
			op = "="
			if b.Op == iq.NEQ {
				op = "!="
			}
			test = func(s string) bool { return (s == value) == (b.Op == iq.EQ) }
		case *iq.RegexLiteral:
			if b.Op != iq.EQREGEX && b.Op != iq.NEQREGEX {
				return false
			}
			value = lit.Val.String()
			op = "REGEXP"
			if (value == ".*" || value == ".*$") && b.Op == iq.EQREGEX {
				return true
			}
			test = func(s string) bool { return lit.Val.MatchString(s) == (b.Op == iq.EQREGEX) }
		default:
			return false
		}
		if len(value) > 1024 || strings.ContainsAny(value, "\\\x00") {
			return false
		}
		condition := fmt.Sprintf("%q %s '%s'", key.Val, op, strings.ReplaceAll(value, "'", "''"))
		if b.Op == iq.NEQREGEX {
			condition = "NOT (" + condition + ")"
		}
		if test("") {
			condition = fmt.Sprintf("(%s OR %q IS NULL)", condition, key.Val)
		}
		p.conditions = append(p.conditions, condition)
		p.tests = append(p.tests, func(row []any) bool { v, _ := row[idx].(string); return test(v) })
		return true
	}
	if expr != nil && !visit(expr) {
		return nil, false
	}
	return p, true
}
