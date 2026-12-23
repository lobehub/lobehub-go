package rules

import (
	"fmt"
	"math"
	"strings"

	"github.com/lobehub/lobehub-go/internal/js"
)

// window is the part of a long text that the model sees: whole lines from the
// start, or the head of a line that is longer than the limit itself.
type window struct {
	content                         string
	endLine, totalLines, totalChars int
	// cut is the number of characters kept of the last line, or -1. The line
	// has cutChars in full.
	cut, cutChars int
}

func cutWindow(source string, limit int) window {
	lines := strings.Split(source, "\n")
	w := window{totalLines: len(lines), totalChars: js.Units(source), cut: -1}
	var kept []string
	used := 0
	for _, line := range lines {
		separator := min(len(kept), 1)
		size := js.Units(line)
		if used+separator+size <= limit {
			kept = append(kept, line)
			used += separator + size
			continue
		}
		if room := limit - used - separator; size > limit && room > 0 {
			head := js.TrimHighSurrogate(js.Head(line, room))
			kept = append(kept, head)
			w.cut, w.cutChars = js.Units(head), size
		}
		break
	}
	w.content, w.endLine = strings.Join(kept, "\n"), len(kept)
	return w
}

// notice tells the model what the window left out; it is empty for a whole
// text. Reader, if not nil, words the call that reads on from a line, and
// readerLimit is how long a line that call can return.
func (w window) notice(reader func(line int) string, readerLimit int) string {
	size := fmt.Sprintf("%d lines, %d characters", w.totalLines, w.totalChars)
	rest := func(line int) string { return fmt.Sprintf(" Lines %d-%d were left out.", line, w.totalLines) }
	switch {
	case w.endLine == 0:
		return fmt.Sprintf("[Line 1 is past the end of this text (%s); nothing was returned. The text is not empty.]", size)
	case w.cut >= 0:
		cut := fmt.Sprintf("[Showing lines 1-%d of %s. Line %d is %d characters long and was cut at %d", w.endLine, size, w.endLine, w.cutChars, w.cut)
		if reader != nil && w.cutChars <= readerLimit {
			return cut + ". To read it in full and continue, " + reader(w.endLine) + ".]"
		}
		next := ""
		if w.endLine < w.totalLines {
			if next = rest(w.endLine + 1); reader != nil {
				next = " To continue with the next line, " + reader(w.endLine+1) + "."
			}
		}
		return cut + "; the rest of that line cannot be paged." + next + "]"
	case w.endLine < w.totalLines:
		next := rest(w.endLine + 1)
		if reader != nil {
			next = " To continue, " + reader(w.endLine+1) + "."
		}
		return fmt.Sprintf("[Showing lines 1-%d of %s.%s]", w.endLine, size, next)
	}
	return ""
}

// TruncateToolResult cuts a tool result to a number of characters and says so.
func TruncateToolResult(content string, limit int) string {
	if js.Units(content) <= limit {
		return content
	}
	w := cutWindow(content, limit)
	return w.content + "\n" + w.notice(nil, math.MaxInt)
}
