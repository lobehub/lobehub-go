package plan

import (
	"bytes"
	"encoding/json"
	"strings"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

type sources struct {
	Content    int `json:"content"`
	Files      int `json:"fileContext"`
	Calls      int `json:"toolCalls"`
	Signatures int `json:"thoughtSignature"`
	Reasoning  int `json:"reasoning"`
	References int `json:"toolCallId"`
	Tools      int `json:"toolDefinition"`
}

type mediaCount struct {
	Audio int `json:"audio"`
	Image int `json:"image"`
	Video int `json:"video"`
}

type counted struct {
	sources
	mediaCount
}

type Accounting struct{ messages map[*v1.ModelMessage]counted }

// MessageContextAccounting is stored with each attempt so a later owner
// never recomputes it against a changed plan. Count the full projected request
// before applying transport prefix elision. Avoid rescanning unchanged text.
func (a *Accounting) JSON(req *v1.StreamModelRequest) string {
	if a.messages == nil || len(a.messages) > 4096 {
		a.messages = make(map[*v1.ModelMessage]counted)
	}
	var by sources
	var media mediaCount
	system, n := estimateTokens(req.SystemRole), len(req.Messages)
	if req.SystemRole != "" {
		n++
	}
	for _, msg := range req.Messages {
		v, hit := a.messages[msg]
		if !hit {
			v = countMessage(msg)
			if len(a.messages) < 4096 {
				a.messages[msg] = v
			}
		}
		if msg.Role == "system" {
			system += v.Content
		} else {
			by.Content += v.Content
		}
		by.Files += v.Files
		by.Calls += v.Calls
		by.References += v.References
		by.Reasoning += v.Reasoning
		by.Signatures += v.Signatures
		media.Image += v.Image
		media.Video += v.Video
		media.Audio += v.Audio
	}
	if Supports(req.Plan.GetRoute(), "tools") {
		for _, def := range req.Plan.Tools {
			by.Tools += definitionTokens(def)
		}
	}
	total := system + by.Content + by.Files + by.Calls + by.Signatures + by.Tools + by.Reasoning + by.References
	raw, _ := json.Marshal(map[string]any{"bySource": by, "system": system, "estimator": "tokenx", "total": total, "messageCount": n, "media": media})
	return string(raw)
}

func definitionTokens(tool *v1.ToolDefinition) int {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(map[string]any{"type": "function", "function": map[string]any{"name": tool.Name, "description": tool.Description, "parameters": json.RawMessage(tool.SchemaJson)}}); err != nil {
		return 0
	}
	return estimateTokens(body.String())
}

func countMessage(m *v1.ModelMessage) counted {
	var out counted
	content := m.Content
	if len(m.Parts) > 0 {
		var text []string
		if content != "" {
			text = append(text, content)
		}
		for _, p := range m.Parts {
			switch {
			case p.Kind == "tool-image":
				out.Image++
			case p.AttachmentRef != "":
				switch mediaKind(p) {
				case "image":
					out.Image++
				case "video":
					out.Video++
				case "audio":
					out.Audio++
				}
			case p.Text != "":
				text = append(text, p.Text)
			}
		}
		content = strings.Join(text, "\n")
	}
	if m.Role == "user" && strings.Contains(content, "<files_info>") {
		var files string
		content, files = splitFiles(content)
		out.Files = estimateTokens(files)
	}
	out.Content = estimateTokens(content)
	out.Reasoning = estimateTokens(m.Reasoning)
	out.Signatures = estimateTokens(m.Signature)
	out.References = estimateTokens(m.ToolCallId)
	for _, call := range m.ToolCalls {
		out.Calls += estimateTokens(call.Id) + estimateTokens(call.Name) + estimateTokens(call.ArgumentsJson) + estimateTokens("function")
		out.Signatures += estimateTokens(call.Signature)
	}
	return out
}

func splitFiles(text string) (string, string) {
	const open, closeTag = "<files_info>", "</files_info>"
	var content, files strings.Builder
	for {
		prefix, tail, ok := strings.Cut(text, open)
		if !ok {
			break
		}
		block, next, ok := strings.Cut(tail, closeTag)
		if !ok {
			break
		}
		content.WriteString(prefix)
		files.WriteString(open)
		files.WriteString(block)
		files.WriteString(closeTag)
		text = next
	}
	content.WriteString(text)
	return content.String(), files.String()
}
