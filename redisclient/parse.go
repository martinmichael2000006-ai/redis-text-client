package redisclient

import "strings"

// ParseLine splits a typed line into arguments, honouring quotes and
// backslash escapes (POSIX shell style).
func ParseLine(line string) ([]string, error) {
	var (
		args        []string
		cur         strings.Builder
		inWord, esc bool
		quote       rune
	)
	for _, c := range line {
		switch {
		case esc:
			// Inside double quotes a backslash only escapes " and \.
			if quote == '"' && c != '"' && c != '\\' {
				cur.WriteByte('\\')
			}
			cur.WriteRune(c)
			esc = false
		case c == '\\' && quote != '\'':
			esc, inWord = true, true
		case quote != 0:
			if c == quote {
				quote = 0
			} else {
				cur.WriteRune(c)
			}
		case c == '"' || c == '\'':
			quote, inWord = c, true
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			if inWord {
				args = append(args, cur.String())
				cur.Reset()
				inWord = false
			}
		default:
			cur.WriteRune(c)
			inWord = true
		}
	}
	if quote != 0 {
		return nil, newError(ErrUsage, "cannot parse command: no closing quotation")
	}
	if esc {
		return nil, newError(ErrUsage, "cannot parse command: no escaped character")
	}
	if inWord {
		args = append(args, cur.String())
	}
	if len(args) == 0 {
		return nil, newError(ErrUsage, "empty command")
	}
	return args, nil
}
