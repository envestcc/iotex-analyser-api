package auth

import (
	"errors"
	"strings"
	"unicode/utf8"
)

// maxLineCol is the width at which normalizeSource starts a new line.
const maxLineCol = 200

// Token size limits. The parser renders a syntax error together with the source
// lines around it, at a cost of roughly a hundred bytes of allocation per
// character of those lines; a long token sits alone on a line, so bounding
// token length bounds that rendering. No name in the schema is anywhere near
// maxNameLen, and string arguments (addresses, hashes, names) are far shorter
// than maxStringLen.
const (
	maxNameLen   = 512
	maxNumberLen = 64
	maxStringLen = 8192
)

var errLexical = errors.New("invalid GraphQL token")

// normalizeSource validates the lexical structure of a GraphQL document in one
// linear pass and returns an equivalent document -- same tokens, comments and
// insignificant commas dropped -- laid out so that every token starts within
// the first maxLineCol columns of its line (a token that does not fit after the
// previous one starts a new line; a long token sits alone on its line).
//
// graphql-go reports a syntax error by rendering the offending source line and
// padding it to the error column one string append at a time, which costs the
// square of the column. A 60KB single-line document with an error at its end
// therefore allocates gigabytes. After this pass every error the parser can
// raise is located at a small column, and every lexical error is raised here,
// in linear time, so the parser's own diagnostics stay cheap. The normalized
// text is used for analysis only; the executor still receives the original
// request.
func normalizeSource(src string) (string, error) {
	var b strings.Builder
	b.Grow(len(src) + len(src)/16 + 1)
	col := 0
	emit := func(tok string) {
		if col > 0 {
			if col+1+len(tok) > maxLineCol {
				b.WriteByte('\n')
				col = 0
			} else {
				b.WriteByte(' ')
				col++
			}
		}
		b.WriteString(tok)
		if strings.ContainsAny(tok, "\n\r") {
			b.WriteByte('\n') // a block string spans lines; restart the column count
			col = 0
		} else {
			col += len(tok)
		}
	}

	i, n := 0, len(src)
	for i < n {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == ',':
			i++
		case c == 0xEF && strings.HasPrefix(src[i:], "\xef\xbb\xbf"): // byte order mark
			i += 3
		case c == '#':
			for i < n && src[i] != '\n' && src[i] != '\r' {
				i++
			}
		case c == '.':
			if !strings.HasPrefix(src[i:], "...") {
				return "", errLexical
			}
			emit("...")
			i += 3
		case strings.IndexByte("!$&():=@[]{|}", c) >= 0:
			emit(src[i : i+1])
			i++
		case isNameStart(c):
			j := i + 1
			for j < n && isNameChar(src[j]) {
				j++
			}
			if j-i > maxNameLen {
				return "", errLexical
			}
			emit(src[i:j])
			i = j
		case c == '-' || (c >= '0' && c <= '9'):
			j, ok := scanNumber(src, i)
			if !ok || j-i > maxNumberLen {
				return "", errLexical
			}
			emit(src[i:j])
			i = j
		case c == '"':
			j, ok := scanString(src, i)
			if !ok || j-i > maxStringLen {
				return "", errLexical
			}
			emit(src[i:j])
			i = j
		default:
			return "", errLexical
		}
	}
	b.WriteByte('\n')
	return b.String(), nil
}

func isNameStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isNameChar(c byte) bool { return isNameStart(c) || (c >= '0' && c <= '9') }

func isDigit(src string, i int) bool { return i < len(src) && src[i] >= '0' && src[i] <= '9' }

// scanNumber scans -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)? starting at i
// and rejects a number that runs straight into a name or a dot.
func scanNumber(src string, i int) (int, bool) {
	j := i
	if src[j] == '-' {
		j++
	}
	if !isDigit(src, j) {
		return 0, false
	}
	if src[j] == '0' {
		j++
		if isDigit(src, j) {
			return 0, false // leading zero
		}
	} else {
		for isDigit(src, j) {
			j++
		}
	}
	if j < len(src) && src[j] == '.' {
		j++
		if !isDigit(src, j) {
			return 0, false
		}
		for isDigit(src, j) {
			j++
		}
	}
	if j < len(src) && (src[j] == 'e' || src[j] == 'E') {
		j++
		if j < len(src) && (src[j] == '+' || src[j] == '-') {
			j++
		}
		if !isDigit(src, j) {
			return 0, false
		}
		for isDigit(src, j) {
			j++
		}
	}
	if j < len(src) && (isNameStart(src[j]) || src[j] == '.') {
		return 0, false
	}
	return j, true
}

// scanString scans a quoted or block string starting at the opening quote at i
// and returns the index just past it.
func scanString(src string, i int) (int, bool) {
	if strings.HasPrefix(src[i:], `"""`) {
		j := i + 3
		for j < len(src) {
			switch {
			case strings.HasPrefix(src[j:], `\"""`):
				j += 4
			case strings.HasPrefix(src[j:], `"""`):
				j += 3
				return j, utf8.ValidString(src[i:j])
			default:
				j++
			}
		}
		return 0, false
	}
	j := i + 1
	for j < len(src) {
		c := src[j]
		switch {
		case c == '"':
			j++
			return j, utf8.ValidString(src[i:j])
		case c == '\\':
			if j+1 >= len(src) {
				return 0, false
			}
			switch src[j+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				j += 2
			case 'u':
				if j+6 > len(src) {
					return 0, false
				}
				for _, h := range []byte(src[j+2 : j+6]) {
					if !(h >= '0' && h <= '9' || h >= 'a' && h <= 'f' || h >= 'A' && h <= 'F') {
						return 0, false
					}
				}
				j += 6
			default:
				return 0, false
			}
		case c < 0x20 && c != '\t':
			return 0, false // includes an unescaped line break
		default:
			j++
		}
	}
	return 0, false
}
