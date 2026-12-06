// Copyright 2026 The claude-code-model-gateway Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"

	gocmp "github.com/google/go-cmp/cmp"
)

// Shell scripts. The rows read shell scripts through one parser that runs nothing, accepts an enumerated subset of bash
// and refuses every other form at every depth, naming it. Supported: quoted, escaped and plain text; NAME=value prefixes;
// <, >, >>, >|, >& and <& with a descriptor; $name, ${name}, ${name:-word}, $?, $0, $@ and $(...) parsed by the same
// rules; &&, ||, |, ; and newlines; if/then/fi; for/in/do/done over literal words; [[ ]]; ! in an if condition; unquoted
// expansions only in assignment values and [[ ]]; and the wrappers sudo, doas, pkexec, run0, env, systemd-run, command -v
// and, where allowed, exec, recorded as layers. Every other construct, command that runs what it is given, nested shell,
// interpreter given code and wrapper option with a separate argument is refused.

// errRwfTUnsupported is wrapped by every refusal of the parser.
var errRwfTUnsupported = errors.New("shell syntax outside the supported subset")

func rwfTRefuse(form string) error { return fmt.Errorf("%w: %s", errRwfTUnsupported, form) }

// rwfTLayer is one wrapper a command passes through: its executable, index in argv, options and assignments.
type rwfTLayer struct {
	exe           string
	at            int
	opts, assigns []string
}

// rwfTCmd is one simple command. words holds its assignments, argv and redirections (operator and target); a literal
// $ or \ is written \$ or \\, so a word that reads as an expansion is one; a substitution is kept as written. subs are
// the parsed substitutions, layers the wrappers and final the command they start; guards the rendered if conditions and
// loops ("for") around it; chained marks a command joined by &&, || or |; cond one in an if condition. toks holds the
// source and spans of each word, a redirection's operator included.
type rwfTCmd struct {
	words         []string
	toks          []rwfTWord
	assigns, line int
	redirs        [][2]string
	subs          []rwfTScript
	layers        []rwfTLayer
	final, guards []string
	chained, cond bool
}

// topLevel reports whether the command always runs and its failure stops a script that runs with errexit.
func (c rwfTCmd) topLevel() bool { return len(c.guards) == 0 && !c.chained && !c.cond }

// source writes the command back as the source of its words, separated by spaces.
func (c rwfTCmd) source() string {
	srcs := make([]string, len(c.toks))
	for i, w := range c.toks {
		srcs[i] = w.src
	}
	return strings.Join(srcs, " ")
}

// argv returns the command's words without its leading assignments and its redirections.
func (c rwfTCmd) argv() []string { return c.words[c.assigns : len(c.words)-len(c.redirs)] }

// rwfTElevators are the elevation helpers the parser records as wrappers.
var rwfTElevators = []string{"sudo", "doas", "pkexec", "run0"}

// elevated reports whether the command passes through an elevation helper.
func (c rwfTCmd) elevated() bool {
	return slices.ContainsFunc(c.layers, func(l rwfTLayer) bool { return slices.Contains(rwfTElevators, path.Base(l.exe)) })
}

// inner returns argv from the first wrapper that is neither an elevation helper nor env, or else the final command.
func (c rwfTCmd) inner() []string {
	for _, l := range c.layers {
		if base := path.Base(l.exe); base != "env" && !slices.Contains(rwfTElevators, base) {
			return c.argv()[l.at:]
		}
	}
	return c.final
}

// rwfTLine is one logical line (physical lines joined at a trailing backslash) and the number of its commands.
type rwfTLine struct{ first, last, cmds int }

// rwfTScript is a parsed script: its logical lines, its commands in order and its for loops (variable, then words).
type rwfTScript struct {
	lines []rwfTLine
	cmds  []rwfTCmd
	loops [][]string
}

// rwfTEach calls visit for every command of s and, at every depth, of its substitutions; nested marks the latter.
func rwfTEach(s rwfTScript, visit func(c rwfTCmd, nested bool), nested ...bool) {
	for _, c := range s.cmds {
		visit(c, len(nested) > 0)
		for _, sub := range c.subs {
			rwfTEach(sub, visit, true)
		}
	}
}

// rwfTTok is a word (op "") or an operator ("\n", "end" or the operator). plain marks a word without quoting, escape or
// expansion; assign, expand and pattern an unquoted leading NAME=, expansion or pattern character.
type rwfTTok struct {
	op, word                       string
	plain, assign, expand, pattern bool
	subs                           []rwfTScript
	line                           int
	rwfTWord
}

// rwfTSpan is a run of a word's source: kind ' ' unquoted text, '\” single-quoted text, '"' double-quoted text, '\\' an
// escaped byte, '$' an unquoted expansion and 'Q' a double-quoted one; text is the literal text or the expansion as
// written.
type rwfTSpan struct {
	kind byte
	text string
}

// rwfTWord is a consumed word's source and its ordered spans.
type rwfTWord struct {
	src   string
	spans []rwfTSpan
}

// span appends text of kind to the word's spans, joining it to a last span of the same kind.
func (w *rwfTWord) span(kind byte, text string) {
	if n := len(w.spans); n > 0 && w.spans[n-1].kind == kind {
		w.spans[n-1].text += text
	} else {
		w.spans = append(w.spans, rwfTSpan{kind, text})
	}
}

// rwfTModes returns a word's quoting as its ordered regions, each a mode and the text it covers, adjacent equal modes
// joined: p unquoted literal text, q quoted or escaped text, v an unquoted and V a quoted expansion.
func rwfTModes(w rwfTWord) string {
	var r rwfTWord
	for _, s := range w.spans {
		r.span(map[byte]byte{' ': 'p', '\'': 'q', '"': 'q', '\\': 'q', '$': 'v', 'Q': 'V'}[s.kind], s.text)
	}
	return fmt.Sprintf("%q", r.spans)
}

var (
	rwfTNameRe   = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	rwfTSimpleRe = regexp.MustCompile(`^\$([A-Za-z_][A-Za-z0-9_]*|[?0@])`)
	rwfTParamRe  = regexp.MustCompile(`^\$\{[A-Za-z_][A-Za-z0-9_]*(:-(\$\?|\$[A-Za-z_][A-Za-z0-9_]*|[A-Za-z0-9_./-]*))?\}`)
	rwfTFdRe     = regexp.MustCompile(`^[0-9]+[<>]`)
	rwfTBlankRe  = regexp.MustCompile(`^([ \t]|\\\n|#[^\n]*)*`)
	rwfTRedirRe  = regexp.MustCompile(`^[0-9]*(<|>|>>|>\||>&|<&)$`)
	rwfTAssignRe = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)=(.*)$`)
)

// rwfTOpRe matches an operator, longest first, and rwfTRefusedOps names the refused ones.
var (
	rwfTOpRe       = regexp.MustCompile(`^(<<|<\(|>\(|&>|\|&|;;|&&|\|\||>>|>\||>&|<&|[()&|;<>])`)
	rwfTRefusedOps = map[string]string{
		"<<": "a heredoc", "<(": "process substitution", ">(": "process substitution", "&>": "a redirection of both outputs",
		"|&": "a pipe of both outputs", ";;": "a case terminator", "(": "a subshell, group or function",
		")": "a subshell, group or function", "&": "a background job",
	}
)

// rwfTSh parses one script, or the body of one command substitution, reading tokens as it needs them.
type rwfTSh struct {
	src                      string
	pos                      int
	nested, exec, have, cond bool
	logical                  []int
	tok                      rwfTTok
	err                      error
	s                        *rwfTScript
	guards                   []string
	condText                 *strings.Builder
}

// rwfTParse parses src; exec allows exec as the first word of an unguarded top-level command.
func rwfTParse(src string, exec bool) (rwfTScript, error) {
	phys := strings.Split(src, "\n")
	logical := make([]int, len(phys))
	var lines []rwfTLine
	for i := 0; i < len(phys); i++ {
		first := i
		for ; (len(phys[i])-len(strings.TrimRight(phys[i], `\`)))%2 == 1 && i+1 < len(phys); i++ {
			logical[i] = len(lines)
		}
		logical[i] = len(lines)
		lines = append(lines, rwfTLine{first: first, last: i})
	}
	s, err := (&rwfTSh{src: src, exec: exec, logical: logical}).parse()
	if err != nil {
		return rwfTScript{}, err
	}
	s.lines = lines
	for _, c := range s.cmds {
		s.lines[c.line].cmds++
	}
	return s, nil
}

// rwfTParseScript parses a workflow run script, in which exec is refused.
func rwfTParseScript(src string) (rwfTScript, error) { return rwfTParse(src, false) }

func (p *rwfTSh) parse() (rwfTScript, error) {
	p.s = new(rwfTScript)
	if err := p.list(""); p.err != nil || err != nil {
		return rwfTScript{}, cmp.Or(p.err, err)
	}
	return *p.s, nil
}

// peek returns the next token without consuming it; a lexical refusal is kept in p.err and reads as the end.
func (p *rwfTSh) peek() rwfTTok {
	if !p.have {
		t, err := p.lex()
		if err != nil {
			p.err, t = cmp.Or(p.err, err), rwfTTok{op: "end"}
		}
		p.tok, p.have = t, true
	}
	return p.tok
}

func (p *rwfTSh) next() { p.have = false }

func (p *rwfTSh) keyword(t rwfTTok, words ...string) bool {
	return t.op == "" && t.plain && slices.Contains(words, t.word)
}

func (p *rwfTSh) skip(ops ...string) {
	for slices.Contains(ops, p.peek().op) {
		p.next()
	}
}

// lex reads the token at p.pos after blanks, line continuations and a comment.
func (p *rwfTSh) lex() (rwfTTok, error) {
	p.pos += len(rwfTBlankRe.FindString(p.src[p.pos:]))
	switch {
	case p.pos >= len(p.src) && p.nested:
		return rwfTTok{}, rwfTRefuse("an unterminated command substitution")
	case p.pos >= len(p.src):
		return rwfTTok{op: "end"}, nil
	}
	line := 0
	if !p.nested {
		line = p.logical[strings.Count(p.src[:p.pos], "\n")]
	}
	switch c := p.src[p.pos]; {
	case c == '\n':
		p.pos++
		return rwfTTok{op: "\n", line: line}, nil
	case c == ')' && p.nested:
		return rwfTTok{op: "end"}, nil
	case strings.IndexByte(";&|()<>", c) >= 0 || rwfTFdRe.MatchString(p.src[p.pos:]):
		fd := strings.TrimRight(rwfTFdRe.FindString(p.src[p.pos:]), "<>")
		op := rwfTOpRe.FindString(p.src[p.pos+len(fd):])
		if form, refused := rwfTRefusedOps[op]; refused {
			return rwfTTok{}, rwfTRefuse(form)
		}
		p.pos += len(fd) + len(op)
		return rwfTTok{op: fd + op, line: line}, nil
	}
	t, err := p.word()
	t.line = line
	return t, err
}

// word reads the word at p.pos.
func (p *rwfTSh) word() (rwfTTok, error) {
	var b strings.Builder
	t, start := rwfTTok{plain: true}, p.pos
	lit := func(c byte) {
		if c == '$' || c == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(c)
	}
	for p.pos < len(p.src) && strings.IndexByte(" \t\n;&|()<>", p.src[p.pos]) < 0 {
		switch c := p.src[p.pos]; {
		case strings.HasPrefix(p.src[p.pos:], "\\\n"):
			p.pos += 2
		case c == '\\' && p.pos+1 == len(p.src):
			return t, rwfTRefuse("a dangling escape at the end of the script")
		case c == '\\':
			t.plain = false
			lit(p.src[p.pos+1])
			t.span('\\', p.src[p.pos+1:p.pos+2])
			p.pos += 2
		case c == '\'':
			body, _, closed := strings.Cut(p.src[p.pos+1:], "'")
			if t.plain = false; !closed {
				return t, rwfTRefuse("an unterminated single quote")
			}
			for _, q := range []byte(body) {
				lit(q)
			}
			t.span('\'', body)
			p.pos += len(body) + 2
		case c == '"':
			t.plain = false
			if err := p.double(&b, &t, lit); err != nil {
				return t, err
			}
		case c == '$':
			t.plain = false
			if err := p.expand(&b, &t, false); err != nil {
				return t, err
			}
		case c == '`':
			return t, rwfTRefuse("a backtick substitution")
		default:
			t.assign = t.assign || (c == '=' && t.plain && rwfTNameRe.MatchString(b.String()))
			t.pattern = t.pattern || strings.IndexByte("*?[]{}", c) >= 0 || (c == '~' && b.Len() == 0)
			lit(c)
			t.span(' ', string(c))
			p.pos++
		}
	}
	t.word, t.src = b.String(), p.src[start:p.pos]
	t.pattern = t.pattern && !slices.Contains([]string{"[", "]", "[[", "]]"}, t.word)
	return t, nil
}

// double reads the double-quoted string that starts at p.pos.
func (p *rwfTSh) double(b *strings.Builder, t *rwfTTok, lit func(byte)) error {
	for p.pos++; p.pos < len(p.src); {
		switch c := p.src[p.pos]; {
		case c == '"':
			p.pos++
			return nil
		case c == '`':
			return rwfTRefuse("a backtick substitution")
		case c == '\\' && p.pos+1 < len(p.src) && strings.IndexByte("$`\"\\\n", p.src[p.pos+1]) >= 0:
			if p.src[p.pos+1] != '\n' {
				lit(p.src[p.pos+1])
				t.span('"', p.src[p.pos+1:p.pos+2])
			}
			p.pos += 2
		case c == '$':
			if err := p.expand(b, t, true); err != nil {
				return err
			}
		default:
			lit(c)
			t.span('"', string(c))
			p.pos++
		}
	}
	return rwfTRefuse("an unterminated double quote")
}

// expand reads the expansion that starts with the $ at p.pos into b, as written; a $ that starts none is literal.
func (p *rwfTSh) expand(b *strings.Builder, t *rwfTTok, quoted bool) error {
	s, n := p.src[p.pos:], 0
	switch {
	case strings.HasPrefix(s, "$(("):
		return rwfTRefuse("arithmetic expansion")
	case strings.HasPrefix(s, "$("):
		sub := &rwfTSh{src: p.src, pos: p.pos + 2, nested: true}
		body, err := sub.parse()
		if err != nil {
			return err
		}
		t.subs, n = append(t.subs, body), sub.pos+1-p.pos
	case strings.HasPrefix(s, "${"):
		if n = len(rwfTParamRe.FindString(s)); n == 0 {
			return rwfTRefuse("a parameter expansion other than ${name} and ${name:-word}")
		}
	default:
		switch n = len(rwfTSimpleRe.FindString(s)); {
		case n > 0:
		case len(s) > 1 && strings.IndexByte("123456789#$!*-", s[1]) >= 0:
			return rwfTRefuse("the special parameter " + s[:2])
		case !quoted && len(s) > 1 && (s[1] == '\'' || s[1] == '"'):
			return rwfTRefuse("ANSI-C or locale quoting")
		default:
			b.WriteString(`\$`)
			t.span(map[bool]byte{false: ' ', true: '"'}[quoted], "$")
			p.pos++
			return nil
		}
	}
	b.WriteString(s[:n])
	t.span(map[bool]byte{false: '$', true: 'Q'}[quoted], s[:n])
	p.pos += n
	t.expand = t.expand || !quoted
	return nil
}

// list parses and-or lists separated by newlines and ; up to the keyword stop, or to the end when stop is "".
func (p *rwfTSh) list(stop string) error {
	ended := func(t rwfTTok) bool { return t.op == "end" || (stop != "" && p.keyword(t, stop)) }
	for n := 0; ; n++ {
		if n > 0 && p.peek().op == ";" {
			p.next()
		}
		if p.skip("\n"); p.peek().op == ";" {
			return rwfTRefuse("a ; without a command before it")
		}
		switch t := p.peek(); {
		case t.op == "end" && stop != "":
			return rwfTRefuse("a block without " + stop)
		case ended(t) && stop != "" && n == 0:
			return rwfTRefuse("an empty block")
		case ended(t):
			return nil
		}
		if p.condText != nil && n > 0 {
			p.condText.WriteString("; ")
		}
		if err := p.andOr(); err != nil {
			return err
		}
		if t := p.peek(); t.op != "\n" && t.op != ";" && !ended(t) {
			return rwfTRefuse("a command that does not end at a separator")
		}
	}
}

// andOr parses pipelines joined by && and ||, in which a compound command may not take part.
func (p *rwfTSh) andOr() error {
	start := len(p.s.cmds)
	for n := 0; ; n++ {
		compound, err := p.pipeline()
		switch op := p.peek().op; {
		case err != nil:
			return err
		case compound && (n > 0 || op == "&&" || op == "||"):
			return rwfTRefuse("a compound command in a list or pipeline")
		case op != "&&" && op != "||":
			p.chain(start, n > 0)
			return nil
		case p.condText != nil:
			p.condText.WriteString(" " + op + " ")
		}
		p.next()
		p.skip("\n")
	}
}

func (p *rwfTSh) chain(from int, chained bool) {
	for i := from; chained && i < len(p.s.cmds); i++ {
		p.s.cmds[i].chained = true
	}
}

// pipeline parses commands joined by |, with ! only in an if condition, and reports whether it is one compound command.
func (p *rwfTSh) pipeline() (bool, error) {
	if p.keyword(p.peek(), "!") {
		if !p.cond {
			return false, rwfTRefuse("a negated command outside an if condition")
		}
		p.condText.WriteString("! ")
		p.next()
	}
	start := len(p.s.cmds)
	for n := 0; ; n++ {
		compound := p.keyword(p.peek(), "if", "for")
		if compound && n > 0 {
			return false, rwfTRefuse("a compound command in a list or pipeline")
		}
		if err := p.command(); err != nil {
			return false, err
		}
		if p.condText != nil && !compound {
			p.condText.WriteString(p.s.cmds[len(p.s.cmds)-1].source())
		}
		if p.peek().op != "|" {
			p.chain(start, n > 0)
			return compound && n == 0, nil
		} else if compound {
			return false, rwfTRefuse("a compound command in a list or pipeline")
		} else if p.condText != nil {
			p.condText.WriteString(" | ")
		}
		p.next()
		p.skip("\n")
	}
}

// rwfTKeywords are the reserved words the subset refuses at a command's position.
var rwfTKeywords = []string{"then", "else", "elif", "fi", "do", "done", "in", "while", "until", "case", "esac", "select", "function", "{", "}", "!", "time", "coproc", "]]"}

func (p *rwfTSh) command() error {
	switch t := p.peek(); {
	case t.op != "" && !rwfTRedirRe.MatchString(t.op):
		return rwfTRefuse("an empty command")
	case p.keyword(t, "if", "for") && p.cond:
		return rwfTRefuse("an if or for inside a condition")
	case p.keyword(t, "if"):
		p.next()
		p.cond, p.condText = true, new(strings.Builder)
		if err := p.list("then"); err != nil {
			return err
		}
		guard := p.condText.String()
		p.cond, p.condText = false, nil
		p.next()
		return p.body(guard, "fi")
	case p.keyword(t, "for"):
		return p.forClause()
	case p.keyword(t, rwfTKeywords...):
		return rwfTRefuse("the keyword " + t.word)
	}
	return p.simple()
}

// forClause parses for NAME in WORDS; do LIST; done, with literal words only.
func (p *rwfTSh) forClause() error {
	p.next()
	name := p.peek()
	if p.next(); !name.plain || !rwfTNameRe.MatchString(name.word) || name.op != "" || !p.keyword(p.peek(), "in") {
		return rwfTRefuse("a for loop without a name and in")
	}
	loop := []string{name.word}
	for p.next(); p.peek().op == ""; p.next() {
		if t := p.peek(); !t.plain || t.pattern {
			return rwfTRefuse("a quote, expansion or pattern in a for list")
		}
		loop = append(loop, p.peek().word)
	}
	if op := p.peek().op; op != ";" && op != "\n" {
		return rwfTRefuse("a for loop without a separator and do")
	}
	p.next()
	if p.skip("\n"); p.peek().op == ";" {
		return rwfTRefuse("a ; without a command before it")
	} else if !p.keyword(p.peek(), "do") {
		return rwfTRefuse("a for loop without a separator and do")
	}
	p.next()
	p.s.loops = append(p.s.loops, loop)
	return p.body("for", "done")
}

// body parses the list of a block up to its closing keyword, guarding its commands with guard.
func (p *rwfTSh) body(guard, end string) error {
	p.guards = append(p.guards, guard)
	if err := p.list(end); err != nil {
		return err
	}
	p.guards = p.guards[:len(p.guards)-1]
	p.next()
	return nil
}

// simple parses a simple command: assignments, words, [[ WORDS ]] and redirections.
func (p *rwfTSh) simple() error {
	c := rwfTCmd{guards: slices.Clone(p.guards), cond: p.cond, line: p.peek().line}
	test, closed, rtoks := false, false, []rwfTWord(nil)
	for t := p.peek(); t.op == "" || (rwfTRedirRe.MatchString(t.op) && !test); t = p.peek() {
		p.next()
		if target := p.peek(); t.op != "" {
			switch {
			case target.op != "":
				return rwfTRefuse("a redirection without a target")
			case target.expand || target.pattern:
				return rwfTRefuse("an unquoted expansion or pattern in a redirection")
			}
			p.next()
			c.redirs, c.subs = append(c.redirs, [2]string{t.op, target.word}), append(c.subs, target.subs...)
			rtoks = append(rtoks, rwfTWord{t.op + target.src, append([]rwfTSpan{{' ', t.op}}, target.spans...)})
			continue
		}
		switch prefix := len(c.words) == c.assigns; {
		case closed:
			return rwfTRefuse("a word after ]]")
		case test:
			closed, test = t.plain && t.word == "]]", !t.plain || t.word != "]]"
		case t.pattern:
			return rwfTRefuse("an unquoted pathname, brace or tilde pattern")
		case t.assign && prefix:
			c.assigns++
		case t.plain && t.word == "[[" && prefix:
			test = true
		case t.expand:
			return rwfTRefuse("an unquoted expansion outside an assignment or [[ ]]")
		}
		c.words, c.subs, c.toks = append(c.words, t.word), append(c.subs, t.subs...), append(c.toks, t.rwfTWord)
	}
	switch {
	case test:
		return rwfTRefuse("an operator or a missing ]] in [[ ]]")
	case len(c.words) == c.assigns && len(c.redirs) > 0:
		return rwfTRefuse("a redirection without a command")
	}
	for _, r := range c.redirs {
		c.words = append(c.words, r[0]+r[1])
	}
	c.toks = append(c.toks, rtoks...)
	if len(c.argv()) > 0 {
		if err := rwfTClassify(&c, p.exec && !p.nested && len(p.guards) == 0 && !p.cond); err != nil {
			return err
		}
	}
	p.s.cmds = append(p.s.cmds, c)
	return nil
}

// rwfTRefusedCmds are commands that run code or other commands in a way the subset does not follow.
var rwfTRefusedCmds = []string{
	"eval", "exec", "source", ".", "trap", "alias", "builtin", "su", "nohup", "timeout", "nice", "setsid", "stdbuf", "xargs", "chroot", "flock", "ionice",
	"chrt", "taskset", "time", "unshare", "nsenter", "busybox", "watch", "script", "find", "parallel", "runuser", "setpriv", "strace", "ltrace", "gdb", "fakeroot",
}

// rwfTArgOpts are the sudo and env options with a separate argument or a string to split; rwfTSystemdFlags the
// systemd-run options without a value, every other one being --name=value.
var (
	rwfTArgOpts = map[string][]string{
		"sudo": {"-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-T", "-U", "--user", "--group", "--close-from", "--chdir", "--host", "--prompt", "--role", "--type", "--command-timeout", "--other-user"},
		"env":  {"-u", "-C", "-S", "--unset", "--chdir", "--split-string"},
	}
	rwfTSystemdFlags = []string{"--wait", "--pipe", "--collect", "--quiet", "--user", "--system", "--scope", "--no-block", "--same-dir"}
)

// rwfTClassify records the wrapper layers of c and the command they start, refusing a form the subset does not follow.
func rwfTClassify(c *rwfTCmd, exec bool) error {
	argv, at := c.argv(), 0
	if exec && argv[0] == "exec" {
		c.layers, at = append(c.layers, rwfTLayer{exe: "exec"}), 1
	}
	for at < len(argv) {
		layer, base := rwfTLayer{exe: argv[at], at: at}, path.Base(argv[at])
		switch at++; {
		case base == "sudo" || base == "env" || base == "systemd-run":
			for ; at < len(argv) && strings.HasPrefix(argv[at], "-") && argv[at] != "-"; at++ {
				name, _, valued := strings.Cut(argv[at], "=")
				short := !strings.HasPrefix(name, "--") && slices.ContainsFunc(rwfTArgOpts[base], func(o string) bool {
					return len(o) == 2 && strings.Contains(name[1:], o[1:])
				})
				if slices.Contains(rwfTArgOpts[base], name) || short || (base == "systemd-run" && !valued && !slices.Contains(rwfTSystemdFlags, name)) {
					return rwfTRefuse("an option of env, sudo or systemd-run that takes a separate argument or splits a string")
				}
				layer.opts = append(layer.opts, argv[at])
			}
			for ; base != "systemd-run" && at < len(argv) && rwfTAssignRe.MatchString(argv[at]); at++ {
				layer.assigns = append(layer.assigns, argv[at])
			}
		case slices.Contains(rwfTElevators, base):
			if at < len(argv) && strings.HasPrefix(argv[at], "-") {
				return rwfTRefuse("an option of " + base)
			}
		case base == "command" && at < len(argv) && (argv[at] == "-v" || argv[at] == "-V"):
			c.final = argv[at-1:]
			return nil
		case base == "command":
			return rwfTRefuse("the wrapper command")
		case slices.Contains(rwfTRefusedCmds, base):
			return rwfTRefuse("the command " + base)
		case slices.Contains([]string{"bash", "sh", "dash", "zsh", "ksh", "fish"}, base):
			return rwfTRefuse("a nested shell")
		case slices.Contains([]string{"awk", "gawk", "mawk"}, base) || (slices.Contains([]string{"python", "python3", "perl", "ruby", "node"}, base) &&
			slices.ContainsFunc(argv[at:], func(o string) bool {
				return slices.Contains([]string{"-", "-c", "-e", "-p", "-E"}, o) || strings.HasPrefix(o, "--eval") || strings.HasPrefix(o, "--print")
			})):
			return rwfTRefuse("an interpreter given code")
		default:
			c.final = argv[at-1:]
			return nil
		}
		c.layers = append(c.layers, layer)
	}
	return rwfTRefuse("a wrapper without a command")
}

// Executable policy. The parser records wrapper layers and the command they start and approves none of them. A caller
// that walks a script semantically passes it to rwfTCheck with its scope, which compares every command position, each
// wrapper layer and the terminal, at every depth, with the scope's declared roles and argv shapes.

// errRwfTPolicy is wrapped by every refusal of an executable policy.
var errRwfTPolicy = errors.New("a command outside the walk's executable policy")

// rwfTScope is one walk's policy. terms maps an executable to the argv shapes that may follow it and wraps a wrapper to
// the options it may take; runner names the variables the runner provides, which may root an executable path when the
// script never assigns them. An executable is its literal spelling, a variable bound once to a literal, a path rooted
// at a runner variable, or "build:PKG" for the output of one go build or go test -c of PKG, directly or by one cp.
// A shape is space-separated tokens: a literal, ? for one operand that does not start with -, % for any one word, *
// for any number of operands and NAME=% for NAME= followed by any value.
type rwfTScope struct {
	terms, wraps map[string][]string
	runner       []string
}

// rwfTMatch reports whether args has the shape.
func rwfTMatch(shape, args []string) bool {
	if len(shape) == 0 {
		return len(args) == 0
	} else if shape[0] == "*" {
		return rwfTMatch(shape[1:], args) || len(args) > 0 && !strings.HasPrefix(args[0], "-") && rwfTMatch(shape, args[1:])
	}
	tok, ok := shape[0], len(args) > 0
	switch {
	case !ok:
	case tok == "?":
		ok = !strings.HasPrefix(args[0], "-")
	case tok != "%" && strings.HasSuffix(tok, "=%"):
		ok = strings.HasPrefix(args[0], strings.TrimSuffix(tok, "%"))
	case tok != "%":
		ok = args[0] == tok
	}
	return ok && rwfTMatch(shape[1:], args[1:])
}

// rwfTBound returns the value of the only assignment of name in s, when that assignment is unconditional, at the top
// level and before position at, and how many assignments of name s makes, a for loop over it included.
func rwfTBound(s rwfTScript, name string, at int) (value string, bound bool, n int) {
	n = len(slices.DeleteFunc(slices.Clone(s.loops), func(l []string) bool { return l[0] != name }))
	for i, c := range s.cmds {
		var words []string
		if argv := c.argv(); len(argv) == 0 {
			words = c.words[:c.assigns]
		} else if argv[0] == "export" {
			words = argv[1:]
		}
		for _, w := range words {
			if m := rwfTAssignRe.FindStringSubmatch(w); m != nil && m[1] == name {
				n++
				value, bound = m[2], i < at && c.topLevel()
			}
		}
	}
	return value, bound && n == 1, n
}

// rwfTResolve returns the executable a command word at position at of s stands for, or "" when a variable it expands
// is neither bound once before it nor provided by the runner and never assigned, or when a word rooted at a bound
// variable is neither that variable's literal value nor the output of a build or cp.
func rwfTResolve(s rwfTScript, at int, w string, runner []string) string {
	for _, name := range rwfTRefs(w) {
		if _, bound, n := rwfTBound(s, name, at); !bound && (n > 0 || !slices.Contains(runner, name)) {
			return ""
		}
	}
	if v, ok, _ := rwfTBound(s, rwfTVar(w), at); ok && len(rwfTRefs(v)) == 0 && !strings.Contains(v, `\`) {
		return v
	}
	for i := at - 1; i >= 0 && len(rwfTRefs(w)) > 0; i-- {
		argv := s.cmds[i].argv()
		switch {
		case !s.cmds[i].topLevel() || len(s.cmds[i].layers) > 0 || len(argv) < 4:
		case argv[0] == "cp" && argv[len(argv)-1] == w:
			return rwfTResolve(s, i, argv[len(argv)-2], runner)
		case argv[0] == "go" && (argv[1] == "build" || argv[1] == "test" && slices.Contains(argv, "-c")) && rwfTOneOf(argv, "-o") == w:
			return "build:" + argv[len(argv)-1]
		}
	}
	if slices.ContainsFunc(rwfTRefs(w), func(name string) bool { _, _, n := rwfTBound(s, name, at); return n > 0 }) {
		return ""
	}
	return w
}

// rwfTOneOf returns the word after the only occurrence of the option opt in argv, or "".
func rwfTOneOf(argv []string, opt string) string {
	if i := slices.Index(argv, opt); i > 0 && i+1 < len(argv) && !slices.Contains(argv[i+1:], opt) {
		return argv[i+1]
	}
	return ""
}

// rwfTCheck compares every command position of s, at every depth, with the scope. A substitution's commands resolve in
// vis, the commands they see: those of the enclosing script with the substitution's own in place before its command.
func rwfTCheck(s rwfTScript, sc rwfTScope) error {
	var check func(vis, sub rwfTScript, from int, where string) error
	check = func(vis, sub rwfTScript, from int, where string) error {
		for i, c := range sub.cmds {
			at := from + i
			for _, l := range c.layers {
				opts, known := sc.wraps[rwfTResolve(vis, at, l.exe, sc.runner)]
				if !known {
					return fmt.Errorf("%w: the wrapper %s%s", errRwfTPolicy, l.exe, where)
				}
				for _, o := range l.opts {
					if !slices.ContainsFunc(opts, func(a string) bool { return rwfTMatch([]string{a}, []string{o}) }) {
						return fmt.Errorf("%w: the option %s of %s%s", errRwfTPolicy, o, l.exe, where)
					}
				}
			}
			if len(c.final) > 0 {
				exe := rwfTResolve(vis, at, c.final[0], sc.runner)
				if shapes, known := sc.terms[exe]; exe == "" {
					return fmt.Errorf("%w: the unresolved executable %s%s", errRwfTPolicy, c.final[0], where)
				} else if !known {
					return fmt.Errorf("%w: the executable %s%s", errRwfTPolicy, c.final[0], where)
				} else if !slices.ContainsFunc(shapes, func(sh string) bool { return rwfTMatch(strings.Fields(sh), c.final[1:]) }) {
					return fmt.Errorf("%w: the arguments of %s%s", errRwfTPolicy, c.final[0], where)
				}
			}
			for _, nested := range c.subs {
				in := rwfTScript{cmds: slices.Insert(slices.Clone(vis.cmds), at, nested.cmds...), loops: slices.Concat(vis.loops, nested.loops)}
				if err := check(in, nested, at, " in a command substitution"); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return check(s, s, 0, "")
}

// Operand helpers: the rows read options, variables and env assignments out of parsed words with these.

// rwfTSubstCmd returns the words of a value that is exactly one substitution of one unchained, unredirected command.
func rwfTSubstCmd(value string) []string {
	body, ok := strings.CutPrefix(value, "$(")
	if body, ok2 := strings.CutSuffix(body, ")"); ok && ok2 {
		if s, err := rwfTParseScript(body); err == nil && len(s.cmds) == 1 && s.cmds[0].topLevel() && len(s.cmds[0].redirs) == 0 {
			return s.cmds[0].words
		}
	}
	return nil
}

// rwfTFlag returns every value given to the long option name, written --name=value or --name value.
func rwfTFlag(words []string, name string) []string {
	var values []string
	for i, w := range words {
		if v, ok := strings.CutPrefix(w, "--"+name+"="); ok {
			values = append(values, v)
		} else if w == "--"+name && i+1 < len(words) {
			values = append(values, words[i+1])
		}
	}
	return values
}

// rwfTOne returns the single value of the option, or "" when it is given zero or several times.
func rwfTOne(words []string, name string) string {
	if v := rwfTFlag(words, name); len(v) == 1 {
		return v[0]
	}
	return ""
}

var (
	rwfTVarRe    = regexp.MustCompile(`^\$(\{([A-Za-z_][A-Za-z0-9_]*)\}|([A-Za-z_][A-Za-z0-9_]*))$`)
	rwfTBracedRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)
	rwfTRefRe    = regexp.MustCompile(`\$\{?([A-Za-z_][A-Za-z0-9_]*)`)
	// rwfTUnescape drops the encoded literal $ and \ of a word, so that what remains of a $ starts an expansion.
	rwfTUnescape = strings.NewReplacer(`\\`, "", `\$`, "")
)

// rwfTVar returns the variable a word refers to when the word is exactly $name or ${name}.
func rwfTVar(word string) string {
	if m := rwfTVarRe.FindStringSubmatch(word); m != nil {
		return m[2] + m[3]
	}
	return ""
}

// rwfTNormalize writes every ${name} of s as $name.
func rwfTNormalize(s string) string { return rwfTBracedRe.ReplaceAllString(s, "$$$1") }

// rwfTRefs returns the variables a word expands, in order, those inside its command substitutions included.
func rwfTRefs(word string) (names []string) {
	for _, m := range rwfTRefRe.FindAllStringSubmatch(rwfTUnescape.Replace(word), -1) {
		names = append(names, m[1])
	}
	return names
}

// rwfTEnv returns the assignments an env command line makes, in order, and the command it then starts.
func rwfTEnv(words []string) (names, values, command []string) {
	i := 0
	for i < len(words) && (path.Base(words[i]) == "env" || strings.HasPrefix(words[i], "-")) {
		i++
	}
	for ; i < len(words); i++ {
		m := rwfTAssignRe.FindStringSubmatch(words[i])
		if m == nil {
			break
		}
		names, values = append(names, m[1]), append(values, m[2])
	}
	return names, values, words[i:]
}

// rwfTEnvValue returns the single value env assigns to name, and whether there is exactly one.
func rwfTEnvValue(names, values []string, name string) (string, bool) {
	if i := slices.Index(names, name); i >= 0 && !slices.Contains(names[i+1:], name) {
		return values[i], true
	}
	return "", false
}

// Parser self-checks: the parser alone, on literal scripts shaped like the corpus and on every checked-in run step; they
// earn no credit for any row. rwfTShow renders each command of a script: guards and flags, words joined by |, wrapper
// layers with their options and the commands of each substitution.
func rwfTShow(s rwfTScript) (out []string) {
	for _, c := range s.cmds {
		head := slices.Clone(c.guards)
		if c.cond {
			head = append(head, "cond")
		}
		if c.chained {
			head = append(head, "chained")
		}
		line := strings.Join(head, " ") + ": " + strings.Join(c.words, "|")
		for _, l := range c.layers {
			line += strings.Replace(" <"+path.Base(l.exe)+"["+strings.Join(l.opts, " ")+"]>", "[]", "", 1)
		}
		for _, sub := range c.subs {
			line += " {" + strings.Join(rwfTShow(sub), "; ") + "}"
		}
		out = append(out, line)
	}
	return out
}

// rwfTForm writes what a command is apart from where it stands: its assignment count and redirections, each word with
// the quoting of its spans, its wrapper layers and the form of every command of its substitutions.
func rwfTForm(c rwfTCmd) string {
	form := fmt.Sprint(c.assigns, c.redirs)
	for i, w := range c.words {
		form += fmt.Sprintf(" %q:%s", w, rwfTModes(c.toks[i]))
	}
	for _, l := range c.layers {
		form += fmt.Sprintf(" <%s %d %q %q>", l.exe, l.at, l.opts, l.assigns)
	}
	for _, sub := range c.subs {
		form += " {"
		for _, nested := range sub.cmds {
			form += rwfTForm(nested) + ";"
		}
		form += "}"
	}
	return form
}

func TestRehearsalShellParserStructure(t *testing.T) {
	const guard = `[ -f "$evidence" ] && [[ $RUNNER_OS == Linux ]] && ! test -L "$evidence"`
	// The last entry of want is the script's loops and logical lines.
	tests := map[string]struct {
		src  string
		exec bool
		want []string
	}{
		"success: an if condition, its body and a one-line for loop own their commands": {
			src: "if ! command -v lsof >/dev/null; then\n  /usr/bin/sudo /usr/bin/env -i PATH=/usr/bin DEBIAN_FRONTEND=noninteractive /usr/bin/apt-get install -y lsof\nfi\n" +
				"for tool in lsof ss; do command -v \"$tool\" >/dev/null || exit 1; done\nif command -v claude >/dev/null; then exit 1; fi",
			want: []string{
				"cond: command|-v|lsof|>/dev/null",
				"! command -v lsof >/dev/null: /usr/bin/sudo|/usr/bin/env|-i|PATH=/usr/bin|DEBIAN_FRONTEND=noninteractive|/usr/bin/apt-get|install|-y|lsof <sudo> <env[-i]>",
				"for chained: command|-v|$tool|>/dev/null", "for chained: exit|1",
				"cond: command|-v|claude|>/dev/null", "command -v claude >/dev/null: exit|1",
				"[[tool lsof ss]] [{0 0 1} {1 1 1} {2 2 0} {3 3 2} {4 4 2}]",
			},
		},
		"success: and-or chains and a negated condition keep their operators": {
			src: "rc=\n./hack/go-test-evidence plain \"$ID\" \"$evidence\" || rc=$?\n" +
				"if [ -f \"$evidence\" ] && [[ $RUNNER_OS == Linux ]] && ! test -L \"$evidence\"; then\n  jq -j '.Output // empty' \"$evidence\" || rc=${rc:-$?}\nfi\nexit \"${rc:-0}\"",
			want: []string{
				": rc=", "chained: ./hack/go-test-evidence|plain|$ID|$evidence", "chained: rc=$?",
				"cond chained: [|-f|$evidence|]", "cond chained: [[|$RUNNER_OS|==|Linux|]]", "cond chained: test|-L|$evidence",
				guard + " chained: jq|-j|.Output // empty|$evidence", guard + " chained: rc=${rc:-$?}", ": exit|${rc:-0}",
				"[] [{0 0 1} {1 1 2} {2 2 3} {3 3 2} {4 4 0} {5 5 1}]",
			},
		},
		"success: nested substitutions, prefix assignments, quoting and redirections": {
			src: "go_bin=$(realpath -e -- \"$(command -v go)\")\nREHEARSAL_STAGE=\"$stage\" \"$tools/x\" runner '$literal' \"a\\$b\" >| \"$out\" 2>&1",
			want: []string{
				`: go_bin=$(realpath -e -- "$(command -v go)") {: realpath|-e|--|$(command -v go) {: command|-v|go}}`,
				`: REHEARSAL_STAGE=$stage|$tools/x|runner|\$literal|a\$b|>|$out|2>&1`, "[] [{0 0 1} {1 1 1}]",
			},
		},
		"success: a continued kill launch records its layers and options": {
			src: "/usr/bin/sudo /usr/bin/env -i PATH=/usr/bin /usr/bin/systemd-run \\\n  --unit=\"$u\" --wait \\\n  --property=\"InaccessiblePaths=$a $b\" \\\n" +
				"  /usr/bin/env -i \"HOME=$k/home\" \"$k/migrate.test\" -test.run='^TestX$'",
			want: []string{`: /usr/bin/sudo|/usr/bin/env|-i|PATH=/usr/bin|/usr/bin/systemd-run|--unit=$u|--wait|--property=InaccessiblePaths=$a $b|/usr/bin/env|-i|HOME=$k/home|$k/migrate.test|-test.run=^TestX\$` +
				` <sudo> <env[-i]> <systemd-run[--unit=$u --wait --property=InaccessiblePaths=$a $b]> <env[-i]>`, "[] [{0 3 1}]"},
		},
		"success: the evidence wrapper's exec form and nested substitution": {
			src:  "set -eu\nroot=$(CDPATH='' cd -- \"$(dirname -- \"$0\")/..\" && pwd -P)\nexec go -C \"$root\" run ./internal/tools/migrationevidence \"$@\"",
			exec: true,
			want: []string{
				": set|-eu",
				`: root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd -P) {chained: CDPATH=|cd|--|$(dirname -- "$0")/.. {: dirname|--|$0}; chained: pwd|-P}`,
				": exec|go|-C|$root|run|./internal/tools/migrationevidence|$@ <exec>", "[] [{0 0 1} {1 1 1} {2 2 1}]",
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			s, err := rwfTParse(tt.src, tt.exec)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if diff := gocmp.Diff(tt.want, append(rwfTShow(s), fmt.Sprint(s.loops, s.lines))); diff != "" {
				t.Errorf("commands, loops and lines (-want +got):\n%s", diff)
			}
		})
	}
	for name, control := range rwfTStructureControls {
		t.Run(name, control)
	}
}

func TestRehearsalShellParserRefusals(t *testing.T) {
	const opt = "an option of env, sudo or systemd-run that takes a separate argument or splits a string"
	tests := map[string]struct{ src, form string }{
		"error: a backtick substitution":                 {"x=`id`", "a backtick substitution"},
		"error: a heredoc":                               {"cat <<EOF\nx\nEOF", "a heredoc"},
		"error: process substitution":                    {"diff <(a) b", "process substitution"},
		"error: arithmetic expansion":                    {"x=$((1+2))", "arithmetic expansion"},
		"error: a background job":                        {"sleep 1 &", "a background job"},
		"error: else":                                    {"if a; then b; else c; fi", "the keyword else"},
		"error: a while loop":                            {"while a; do b; done", "the keyword while"},
		"error: case":                                    {"case x in a) b;; esac", "the keyword case"},
		"error: a negated command outside a condition":   {"! a", "a negated command outside an if condition"},
		"error: a compound command in an and-or list":    {"a && if b; then c; fi", "a compound command in a list or pipeline"},
		"error: an if inside a condition":                {"if if a; then b; fi; then c; fi", "an if or for inside a condition"},
		"error: an unquoted expansion in a command word": {"rm -rf $dir", "an unquoted expansion outside an assignment or [[ ]]"},
		"error: an unquoted pattern":                     {"rm -f *.log", "an unquoted pathname, brace or tilde pattern"},
		"error: an unquoted redirection target":          {"a > $out", "an unquoted expansion or pattern in a redirection"},
		"error: another parameter expansion":             {`echo "${x#y}"`, "a parameter expansion other than ${name} and ${name:-word}"},
		"error: ANSI-C quoting":                          {"printf $'a'", "ANSI-C or locale quoting"},
		"error: a substitution in a for list":            {"for x in $(ls); do a; done", "a quote, expansion or pattern in a for list"},
		"error: eval":                                    {"eval x", "the command eval"},
		"error: eval in a nested substitution":           {`x=$(printf %s "$(eval id)")`, "the command eval"},
		"error: exec where it is not allowed":            {"exec x", "the command exec"},
		"error: a nested shell with combined flags":      {"/bin/bash -ec 'id'", "a nested shell"},
		"error: an interpreter given code":               {"python3 -c 'print(1)'", "an interpreter given code"},
		"error: env splitting a string":                  {"env -iS 'a b' id", opt},
		"error: a sudo option with an argument":          {"sudo -u root id", opt},
		"error: a short systemd-run option":              {"/usr/bin/systemd-run -p User=x id", opt},
		"error: su":                                      {"su -c id root", "the command su"},
		"error: a doas option":                           {"doas -u root id", "an option of doas"},
		"error: an unsupported wrapper around sudo":      {"nohup sudo id", "the command nohup"},
		"error: xargs starting sudo":                     {"printf x | xargs sudo rm", "the command xargs"},
		"error: command as a wrapper":                    {"command sudo id", "the wrapper command"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := rwfTParseScript(tt.src); !rwfTTypedRefusal(err, tt.form) {
				t.Errorf("parse %q: error %v, want a refusal wrapping %q that names %q", tt.src, err, errRwfTUnsupported, tt.form)
			}
		})
	}
	for name, control := range rwfTRefusalControls {
		t.Run(name, control)
	}
	for name, control := range rwfTParserRefusalControls {
		t.Run(name, control)
	}
}

// rwfTRefusedSteps are the sources outside the rows' bash walk (every rehearsal run step, the evidence wrapper, the
// checks job's tool install and test steps) that the parser refuses, each with its refusal, traced by hand. Every other
// source must be accepted; the rows read the listed ones only through their narrower rules and scope checks.
var rwfTRefusedSteps = map[string]string{
	"test.yaml: checks: Resolve conformance phase":                                                        "a heredoc",
	"test.yaml: publish-conformance-export: Verify attempt evidence and candidate":                        "an operator or a missing ]] in [[ ]]",
	"test.yaml: node-baseline-darwin: Prepare the attempt directory":                                      "the keyword {",
	"test.yaml: node-baseline-darwin: Record the attempt outcome":                                         "an operator or a missing ]] in [[ ]]",
	"test.yaml: node-baseline-darwin-interrupt: Prepare the attempt directory":                            "the keyword {",
	"rehearsal-capability-inventory.yaml: inventory: Collect unprivileged read-only capability inventory": "an interpreter given code",
	"go-test-evidence": "a subshell, group or function",
}

func TestRehearsalShellParserCorpus(t *testing.T) {
	tests, err := rwfTCorpus(os.DirFS(rwfTRepo), rwfTWrapper, rwfTEvidenceRun)
	if err != nil {
		t.Fatal(err)
	}
	for name, src := range tests {
		t.Run(name, func(t *testing.T) {
			exec := name == path.Base(rwfTWrapper)
			s, err := rwfTParse(src, exec)
			if form, refused := rwfTRefusedSteps[name]; refused {
				if !rwfTTypedRefusal(err, form) {
					t.Errorf("error %v, want a refusal wrapping %q that names %q", err, errRwfTUnsupported, form)
				}
				return
			}
			if err != nil {
				t.Fatalf("a step of the walk or the corpus is refused: %v", err)
			}
			// Every command's source, which is what rwfTRender writes for a command's unchanged words, parses back to the same
			// form: words and their quoting, assignments, redirections, layers and substitutions.
			for _, c := range s.cmds {
				back, err := rwfTParse(c.source(), exec)
				if err != nil || len(back.cmds) != 1 || rwfTForm(back.cmds[0]) != rwfTForm(c) {
					t.Errorf("%s renders as %q, which parses back to %v (%v)", rwfTForm(c), c.source(), back.cmds, err)
				}
			}
		})
	}
}

// rwfTTypedRefusal reports whether err is the parser's refusal of form: it wraps errRwfTUnsupported and names form.
func rwfTTypedRefusal(err error, form string) bool {
	return errors.Is(err, errRwfTUnsupported) && err.Error() == errRwfTUnsupported.Error()+": "+form
}

// rwfTParserControl requires every script of accept to parse without error and every script of refuse to be the
// parser's typed refusal of form; an error that only reads the same does not pass. A panic of the parser is recovered
// around that one call and reported as the script's failure, never as a refusal.
func rwfTParserControl(accept []string, form string, refuse ...string) func(t *testing.T) {
	return func(t *testing.T) {
		if look := errors.New(errRwfTUnsupported.Error() + ": " + form); rwfTTypedRefusal(look, form) {
			t.Errorf("an error that only reads %q passes for the parser's refusal", look)
		}
		for _, src := range append(slices.Clone(accept), refuse...) {
			err := func() (err error) {
				defer func() {
					if r := recover(); r != nil {
						err = fmt.Errorf("the parser panicked: %v", r)
					}
				}()
				_, err = rwfTParseScript(src)
				return err
			}()
			switch refused := slices.Contains(refuse, src); {
			case refused && !rwfTTypedRefusal(err, form):
				t.Errorf("parse %q: error %v, want a refusal wrapping %q that names %q", src, err, errRwfTUnsupported, form)
			case !refused && err != nil:
				t.Errorf("parse %q: error %v, want it accepted", src, err)
			}
		}
	}
}

// rwfTFixtureScope is the inert policy of the executable controls: printf with its one literal format, an export of one
// literal name with one literal value and a tool rooted at the one runner variable as the terminals, and env -i as the
// one wrapper.
var rwfTFixtureScope = rwfTScope{terms: map[string][]string{"printf": {"%s ?"}, "export": {"FIXTURE_DIR=$RUNNER_TEMP/fixture"}, "$RUNNER_TEMP/fixture-tool": {"?"}}, wraps: map[string][]string{"env": {"-i"}}, runner: []string{"RUNNER_TEMP"}}

// rwfTPolicyRefusal reports whether err is the executable policy's refusal for reason: it wraps errRwfTPolicy and
// gives reason.
func rwfTPolicyRefusal(err error, reason string) bool {
	return errors.Is(err, errRwfTPolicy) && err.Error() == errRwfTPolicy.Error()+": "+reason
}

// rwfTPolicyControl requires every script of accept and refuse to parse, every script of accept to pass the fixture
// scope with no error, and each script of refuse to be the policy's typed refusal for the reason given; an error that
// only reads the same does not pass.
func rwfTPolicyControl(accept []string, refuse map[string]string) func(t *testing.T) {
	return func(t *testing.T) {
		rwfTScopeControl(t, "the fixture scope", rwfTFixtureScope, false, accept, refuse)
	}
}

// rwfTScopeControl requires of the scope sc, named where in its messages, what rwfTPolicyControl requires of the
// fixture scope; exec parses the scripts with exec allowed, as the walk of the evidence wrapper does. The scripts of
// refuse are checked in sorted order.
func rwfTScopeControl(t *testing.T, where string, sc rwfTScope, exec bool, accept []string, refuse map[string]string) {
	t.Helper()
	for src, reason := range refuse {
		if look := errors.New(errRwfTPolicy.Error() + ": " + reason); rwfTPolicyRefusal(look, reason) {
			t.Errorf("check %q in %s: an error that only reads %q passes for the policy's refusal", src, where, look)
		}
	}
	for _, src := range append(slices.Sorted(maps.Keys(refuse)), accept...) {
		s, err := rwfTParse(src, exec)
		if err == nil {
			err = rwfTCheck(s, sc)
		}
		switch reason, refused := refuse[src]; {
		case refused && !rwfTPolicyRefusal(err, reason):
			t.Errorf("check %q in %s: error %v, want a refusal wrapping %q for %q", src, where, err, errRwfTPolicy, reason)
		case !refused && err != nil:
			t.Errorf("check %q in %s: error %v, want it accepted", src, where, err)
		}
	}
}

// rwfTParserRefusalControls are the parser's and the executable policy's controls, registered under the refusal
// test beside the census controls of rwfTRefusalControls, one leaf each.
var rwfTParserRefusalControls = map[string]func(t *testing.T){
	"unclassified_terminal": func(t *testing.T) {
		rwfTPolicyControl([]string{"printf '%s' ok", "fixture_command=printf\n\"$fixture_command\" '%s' ok", `"$RUNNER_TEMP/fixture-tool" ok`, `x=$(fixture_other=1; "$RUNNER_TEMP/fixture-tool" ok)`, `export FIXTURE_DIR="$RUNNER_TEMP/fixture"`}, map[string]string{
			`"$fixture_command" ok`: "the unresolved executable $fixture_command", "fixture-unlisted ok": "the executable fixture-unlisted", `x=$(RUNNER_TEMP=/tmp/x; "$RUNNER_TEMP/fixture-tool" ok)`: "the unresolved executable $RUNNER_TEMP/fixture-tool in a command substitution",
			"RUNNER_TEMP=/tmp/x\n\"$RUNNER_TEMP/fixture-tool\" ok": "the unresolved executable $RUNNER_TEMP/fixture-tool", "d=$(printf '%s' /tmp/x)\n\"$d/fixture-tool\" ok": "the unresolved executable $d/fixture-tool",
			// export takes only its literal name and value, and printf only its literal format: a generated name, another value
			// form and a format that could be read as an option are each refused by the shape of their arguments.
			`export "$fixture_name=$RUNNER_TEMP/fixture"`: "the arguments of export", `export FIXTURE_DIR="$(printf '%s' /tmp/x)"`: "the arguments of export",
			`printf "$fixture_format" ok`: "the arguments of printf",
		})(t)
		// The real scopes the walks own are held to their declared rules the same way, each through its own table: an inert
		// operand the rule accepts beside near neighbours it refuses by the shape of their arguments, so that a real table
		// that admits an operand or form outside its policy fails here even while the fixture scope stays restrictive. The
		// formats are raw strings, so each word is the encoded \n of the tables.
		for _, w := range []struct {
			where  string
			sc     rwfTScope
			exec   bool
			accept []string
			refuse map[string]string
		}{
			{"the promote scope's export", rwfTPromoteScope, false, []string{"export TMPDIR=/tmp", `export GOBIN="$RUNNER_TEMP/go-tools"`}, map[string]string{
				"export TMPDIR=/tmp/fixture": "the arguments of export", "export FIXTURE_DIR=/tmp": "the arguments of export",
			}},
			{"the promote scope's printf", rwfTPromoteScope, false, []string{`printf '%s\n' ok`}, map[string]string{
				`printf '%s' ok`: "the arguments of printf", `printf -v fixture_var '%s\n' ok`: "the arguments of printf",
			}},
			{"the marker scope's printf", rwfTMarkerScope, false, []string{`printf 'incomplete\n'`}, map[string]string{
				`printf 'complete\n'`: "the arguments of printf", `printf -v fixture_var 'incomplete\n'`: "the arguments of printf",
			}},
			{"the wrapper scope's go", rwfTWrapperScope, true, []string{`exec go -C "$root" run ./internal/tools/migrationevidence "$@"`}, map[string]string{
				`exec go -C "$root" run ./internal/tools/fixture "$@"`: "the arguments of go",
			}},
		} {
			rwfTScopeControl(t, w.where, w.sc, w.exec, w.accept, w.refuse)
		}
	},
	"unclassified_wrapped_terminal": rwfTPolicyControl([]string{"env -i printf '%s' ok"}, map[string]string{"env -i fixture-unlisted ok": "the executable fixture-unlisted"}),
	"unclassified_nested_terminal": rwfTPolicyControl([]string{`printf '%s' "$(printf '%s' ok)"`}, map[string]string{
		`printf '%s' "$(fixture-unlisted ok)"`: "the executable fixture-unlisted in a command substitution",
	}),
	"unclassified_wrapper_option": rwfTPolicyControl([]string{"env -i printf '%s' ok"}, map[string]string{"env --fixture-option printf '%s' ok": "the option --fixture-option of env"}),
	"dangling_bare_escape": rwfTParserControl([]string{`printf x\ y`, "printf x \\\n  y", `x="$(printf '%s' \\)"`},
		"a dangling escape at the end of the script", `printf x \`, `x="$(printf x \`),
	"leading_list_separator": rwfTParserControl([]string{" \t# a comment\n\n  printf x", "if printf a; then\n  # a comment\n\n  printf x\nfi"},
		"a ; without a command before it", "; printf x", "if printf a; then ; printf x; fi"),
	"repeated_list_separator": rwfTParserControl([]string{"printf x;\n\n\nprintf y", "for v in a b; do printf x; done", "for v in a b;\n\ndo printf x\ndone"},
		"a ; without a command before it", "printf x; ; printf y", "printf x;\n; printf y", "for v in a b; ; do printf x; done", "for v in a b;\n; do printf x; done"),
}
