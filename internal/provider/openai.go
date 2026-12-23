package provider

import (
	"encoding/base64"
	"slices"
	"strings"

	"github.com/lobehub/lobehub-go/internal/js"
)

// Port of core/openaiCompatible and core/protocols/openaiChatCompletions, the
// request side.

// openAIRuntime is one runtime built by createOpenAICompatibleRuntime.
type openAIRuntime struct {
	baseURL string
	// fixedBase ignores the channel's address, which baseURL was derived from.
	fixedBase bool
	// window names the vendor whose model cards bound the prompt before it is sent.
	window string
	// payload is chatCompletion.handlePayload. The result asks for the Responses
	// API by setting apiMode.
	payload func(*conversion, *js.Object) (*js.Object, error)
	// anchorTools decides tool placement when the channel does not.
	anchorTools        func(c *conversion, base string) bool
	useResponses       bool
	useResponsesModels []string
	forceImageBase64   bool
	supportsAudio      bool
	// cacheKeyPrefix adds a prompt_cache_key for models beyond OpenAI's own.
	cacheKeyPrefix string
	// responses is responses.handlePayload.
	responses func(*conversion, *js.Object) *js.Object
	// responsesAnchoring picks how the Responses API declares activated tools.
	responsesAnchoring func(c *conversion, base, model string) string
	// chat reads the response; the zero value reads it as OpenAI's.
	chat *chatReader
	// refuse replaces the usual classification of a failed call.
	refuse func(*reading, *ModelError) *Failure
}

// badInput is an error the TypeScript runtime throws before the request.
func badInput(message string) error {
	return &RefusedError{Type: "AgentRuntimeError", Message: message}
}

func defaultStream(payload *js.Object) any {
	if stream := payload.Get("stream"); !js.Nullish(stream) {
		return stream
	}
	return true
}

func matchesAny(model string, parts []string) bool {
	return slices.ContainsFunc(parts, func(part string) bool { return strings.Contains(model, part) })
}

func (c *conversion) wantsResponses(runtime openAIRuntime, payload *js.Object) bool {
	model, mode := js.AsString(payload.Get("model")), payload.Get("apiMode")
	if isResponsesModel(model) {
		return true
	}
	if mode == "chatCompletion" {
		return false
	}
	channel := js.AsObject(c.option("chatCompletion"))
	use, models := runtime.useResponses, runtime.useResponsesModels
	if flag := channel.Get("useResponse"); !js.Nullish(flag) {
		use = js.Truthy(flag)
	}
	if list := channel.Get("useResponseModels"); !js.Nullish(list) {
		models = stringList(list)
	}
	if mode == "responses" && (model == "" || len(models) == 0) {
		return true
	}
	return use && mode != "responses" || model != "" && matchesAny(model, models)
}

func (c *conversion) openAI(runtime openAIRuntime, payload, plan *js.Object) (*Request, error) {
	base := js.Trim(js.AsString(c.option("baseURL")))
	if base == "" || runtime.fixedBase {
		base = runtime.baseURL
	}
	c.base = base
	payload = payload.Without("responseMode")
	if tools, ok := js.AsArray(payload.Get("tools")); ok {
		payload.Set("tools", normalizeTools(tools))
	}
	model := js.AsString(payload.Get("model"))
	if c.wantsResponses(runtime, payload) {
		payload = payload.With("apiMode", "responses")
	} else if plan != nil {
		anchor, set := c.channelAnchoring(model)
		if !set && runtime.anchorTools != nil {
			anchor = runtime.anchorTools(c, base)
		}
		if anchor {
			payload = anchorToolsInResults(payload, plan)
		}
	}
	if runtime.window != "" {
		if err := c.fitContext(payload, runtime.window); err != nil {
			return nil, err
		}
	}
	handled := payload.With("stream", defaultStream(payload))
	if runtime.payload != nil {
		var err error
		if handled, err = runtime.payload(c, payload); err != nil {
			return nil, err
		}
	}
	if handled.Get("apiMode") == "responses" {
		return c.openAIResponses(runtime, payload, plan, base)
	}

	handled = withModelSampling(handled)
	requested := js.AsString(handled.Get("model"))
	messages, _ := js.AsArray(handled.Get("messages"))
	messages, err := c.completionMessages(runtime, requested, c.requestModel(requested, model), messages)
	if err != nil {
		return nil, err
	}
	body := handled.Without("apiMode", "preserveThinking").Set("messages", messages).Set("user", c.user())
	c.setCacheKey(runtime, body)
	usage := js.Undefined
	if js.Truthy(handled.Get("stream")) {
		usage = js.Obj("include_usage", true)
	}
	body.Set("stream_options", usage).Set("model", c.requestModelValue(body.Get("model"), model))
	request := c.openAIRequest(base, "/chat/completions", "*/*", body)
	request.reading = c.openAIReading(runtime, base)
	request.reading.streaming = js.Truthy(handled.Get("stream"))
	request.reading.includeUsage = !js.IsUndefined(usage)
	request.reading.thoughtScope = c.signatureScope("thought_signature", c.requestModel(requested, model), "chat_completions")
	reader := openAIChat(nil)
	if runtime.chat != nil {
		reader = *runtime.chat
	}
	request.reading.open = reader.open
	return request, nil
}

// openAIReading is what reading any response of an OpenAI-compatible runtime needs.
func (c *conversion) openAIReading(runtime openAIRuntime, base string) *reading {
	model := js.AsString(c.Payload.Get("model"))
	r := &reading{
		provider: c.Route.Provider, model: model, pricing: c.catalog().pricing(c.Route.Provider, model),
		endpoint: base, address: base, deployment: c.Payload.Get("deploymentName"), unreachable: unreachable,
	}
	if base != runtime.baseURL {
		r.endpoint = desensitizeURL(base)
	}
	r.refuse = r.openAIFailure
	if runtime.refuse != nil {
		r.refuse = func(e *ModelError) *Failure { return runtime.refuse(r, e) }
	}
	return r
}

func (c *conversion) user() any {
	if c.Options.User == "" {
		return js.Undefined
	}
	return c.Options.User
}

// channelAnchoring is the channel's own answer to where activated tools go.
func (c *conversion) channelAnchoring(model string) (on, set bool) {
	// LobeHub's own channels anchor for DeepSeek V4 unless they say otherwise.
	if c.Route.Provider == "lobehub" && !c.Route.Options.Has("toolResultAnchoring") && isDeepSeekV4(model) {
		return true, true
	}
	return parseAnchoring(js.AsString(c.option("toolResultAnchoring")))
}

// requestModel is withMappedRequestModel: only the logical id is mapped, not an
// id the vendor code already replaced.
func (c *conversion) requestModel(requested, logical string) string {
	if requested == logical {
		return c.mappedModel(logical)
	}
	return requested
}

func (c *conversion) requestModelValue(requested any, logical string) any {
	if model := js.AsString(requested); model != "" {
		return c.requestModel(model, logical)
	}
	return requested
}

func withModelSampling(payload *js.Object) *js.Object {
	temperature, topP := payload.Get("temperature"), payload.Get("top_p")
	nextTemperature, nextTopP := resolveModelSampling(js.AsString(payload.Get("model")), temperature, topP, false)
	out := payload.Clone()
	if !js.Nullish(temperature) {
		out.Set("temperature", nextTemperature)
	}
	if !js.Nullish(topP) {
		out.Set("top_p", nextTopP)
	}
	return out
}

func (c *conversion) setCacheKey(runtime openAIRuntime, body *js.Object) {
	model := js.AsString(body.Get("model"))
	if c.Options.User == "" || !js.IsUndefined(body.Get("prompt_cache_key")) {
		return
	}
	if strings.HasPrefix(model, "gpt-") || keyedSeries.MatchString(model) || model == "chat-latest" ||
		runtime.cacheKeyPrefix != "" && strings.HasPrefix(model, runtime.cacheKeyPrefix) {
		body.Set("prompt_cache_key", "lobe:"+c.Options.User+":"+model)
	}
}

func (c *conversion) openAIRequest(base, path, accept string, body *js.Object) *Request {
	var headers headerSet
	headers.set("accept", "application/json")
	headers.set("content-type", "application/json")
	headers.set("authorization", "Bearer "+c.Route.APIKey)
	headers.setAll(js.AsObject(c.option("defaultHeaders")))
	headers.set("content-type", "application/json")
	if accept != "" {
		headers.set("accept", accept)
	}
	target := strings.TrimSuffix(base, "/") + path
	return &Request{
		Method: "POST", URL: target, Headers: headers, Body: js.Stringify(c.Route.Rewrites.apply(target, body)),
	}
}

// completionMessages is convertOpenAIMessages.
func (c *conversion) completionMessages(runtime openAIRuntime, model, upstream string, messages []any) ([]any, error) {
	name := strings.ToLower(model)
	replaysReasoning := matchesAny(name, []string{"deepseek", "glm", "kimi"})
	scope := c.signatureScope("thought_signature", upstream, "chat_completions")
	converted := make([]any, len(messages))
	for i, item := range messages {
		message := js.AsObject(item)
		content := message.Get("content")
		if _, isText := content.(string); !isText {
			parts, _ := js.AsArray(content)
			content = outgoingParts(message, parts)
			if parts, ok := js.AsArray(content); ok {
				for j, part := range parts {
					next, err := c.completionPart(runtime, js.AsObject(part))
					if err != nil {
						return nil, err
					}
					parts[j] = next
				}
			}
		}
		out := js.Obj("content", content, "role", message.Get("role"))
		copyDefined := func(key string, value any) {
			if !js.IsUndefined(value) {
				out.Set(key, value)
			}
		}
		copyDefined("name", message.Get("name"))
		calls := message.Get("tool_calls")
		if list, ok := js.AsArray(calls); ok {
			calls = mapObjects(list, func(call *js.Object) *js.Object {
				if !js.Truthy(call.Get("thoughtSignature")) {
					return call
				}
				rest := call.Without("thoughtSignature")
				if signature := resolveSignature(call.Get("thoughtSignature"), scope, "thought_signature"); signature != "" {
					rest.Set("thoughtSignature", signature)
				}
				return rest
			})
		}
		copyDefined("tool_calls", calls)
		for _, key := range []string{"tool_call_id", "function_call", "reasoning_content", "reasoning_details"} {
			copyDefined(key, message.Get(key))
		}
		if message.Get("role") == "assistant" && replaysReasoning && js.IsUndefined(out.Get("reasoning_content")) {
			if text, ok := js.AsObject(message.Get("reasoning")).Get("content").(string); ok {
				out.Set("reasoning_content", text)
			} else if strings.Contains(name, "deepseek-reasoner") || isDeepSeekV4(model) {
				out.Set("reasoning_content", "")
			}
		}
		converted[i] = out
	}
	return liftToolMedia(converted), nil
}

// outgoingParts is filterOutgoingContentParts: a list, or the replacement for
// an assistant message with nothing left to say.
func outgoingParts(message *js.Object, parts []any) any {
	assistant := message.Get("role") == "assistant"
	kept := []any{}
	for _, item := range parts {
		part := js.AsObject(item)
		if part.Get("type") == "thinking" || assistant && part.Get("type") == "text" && !js.Truthy(part.Get("text")) {
			continue
		}
		kept = append(kept, item)
	}
	if len(kept) > 0 || !assistant {
		return kept
	}
	if len(toolCalls(message)) > 0 {
		return nil
	}
	return ""
}

const attachedMedia = "[Image output attached below]"

// joinTexts is the text left in a tool result once its media is taken out.
func joinTexts(parts []any, hasMedia bool) string {
	var texts []string
	for _, item := range parts {
		part := js.AsObject(item)
		if text, ok := part.Get("text").(string); ok && part.Get("type") == "text" {
			texts = append(texts, text)
		}
	}
	text := strings.Join(texts, "\n\n")
	if text == "" && hasMedia {
		return attachedMedia
	}
	return text
}

// liftToolMedia is extractToolMessageImages: a tool message only takes text, so
// its media follows the batch of results in a user message.
func liftToolMedia(messages []any) []any {
	out := make([]any, 0, len(messages))
	var pending []any
	flush := func() {
		if pending != nil {
			out = append(out, js.Obj("content", pending, "role", "user"))
			pending = nil
		}
	}
	for _, item := range messages {
		message := js.AsObject(item)
		if message.Get("role") != "tool" {
			flush()
			out = append(out, message)
			continue
		}
		parts, ok := js.AsArray(message.Get("content"))
		if !ok {
			out = append(out, message)
			continue
		}
		var media []any
		for _, part := range parts {
			if kind := js.AsObject(part).Get("type"); kind == "image_url" || kind == "video_url" {
				media = append(media, part)
			}
		}
		if len(media) > 0 {
			pending = append(pending, textBlock("Image output of tool call "+js.ToString(message.Get("tool_call_id"))+":"))
			pending = append(pending, media...)
		}
		out = append(out, message.With("content", joinTexts(parts, len(media) > 0)))
	}
	flush()
	return out
}

// completionPart is convertMessageContent.
func (c *conversion) completionPart(runtime openAIRuntime, part *js.Object) (*js.Object, error) {
	switch kind := js.AsString(part.Get("type")); kind {
	case "audio_url":
		return c.inputAudio(runtime, part)
	case "image_url", "video_url":
		record := js.AsObject(part.Get(kind))
		uri := js.AsString(record.Get("url"))
		if _, _, ok := splitDataURI(uri); ok || !isURL(uri) {
			return part, nil
		}
		name := "LLM_VISION_IMAGE_USE_BASE64"
		if kind == "video_url" {
			name = "LLM_VISION_VIDEO_USE_BASE64"
		}
		if kind == "video_url" || !runtime.forceImageBase64 {
			if value, _ := c.env(name); value != "1" {
				return part, nil
			}
		}
		source, err := c.download(uri)
		if source == nil {
			if kind == "video_url" {
				err = nil // logged by the TypeScript runtime, which then sends the URL
			}
			return part, err
		}
		mime := source.MIME
		if kind == "image_url" {
			mime = resolveBytesType(mime, source.Data)
		} else if !strings.HasPrefix(mime, "video/") || len(source.Data) > 100*megabyte {
			return part, nil
		}
		return part.With(kind, record.With("url", dataURI(mime, source.Data))), nil
	}
	return part, nil
}

func dataURI(mime string, data []byte) string {
	return "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)
}

// download returns nil without an error after noting the file as a missing input.
func (c *conversion) download(uri string) (*Media, error) {
	if !isRemoteURL(uri) {
		return nil, badInput("cannot download " + uri)
	}
	if c.Assets != nil {
		if asset, ok := c.Assets.Asset(uri); ok && asset.Source != nil {
			return asset.Source, nil
		}
	}
	c.lack("assets[%s]", uri)
	return nil, nil
}

const audioLimit = 20 * megabyte

func (c *conversion) inputAudio(runtime openAIRuntime, part *js.Object) (*js.Object, error) {
	if !runtime.supportsAudio {
		return nil, badInput("Audio input is not supported by this provider runtime")
	}
	uri := js.AsString(js.AsObject(part.Get("audio_url")).Get("url"))
	_, data, inline := splitDataURI(uri)
	if !inline {
		if !isURL(uri) {
			return nil, badInput("Invalid audio URL: " + uri)
		}
		source, err := c.download(uri)
		if source == nil {
			return part, err
		}
		if len(source.Data) > audioLimit {
			return nil, badInput("the audio file is too large")
		}
		data = base64.StdEncoding.EncodeToString(source.Data)
	}
	format := openAIAudioFormat(data)
	if format == "" {
		return nil, badInput("OpenAI audio input only supports WAV or MP3 files")
	}
	return js.Obj("input_audio", js.Obj("data", data, "format", format), "type", "input_audio"), nil
}

func openAIAudioFormat(data string) string {
	b := decodeBase64(base64Head(data))
	switch {
	case len(b) >= 12 && string(b[:4]) == "RIFF" && string(b[8:12]) == "WAVE":
		return "wav"
	case len(b) >= 3 && string(b[:3]) == "ID3", len(b) >= 2 && b[0] == 0xFF && b[1]&0xE0 == 0xE0 && b[1]>>1&3 != 0:
		return "mp3"
	}
	return ""
}
