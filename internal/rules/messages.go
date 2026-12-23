package rules

func isTodoChange(identifier, api any) bool {
	return identifier == "lobe-agent" && (api == "clearTodos" || api == "createTodos" || api == "updateTodos")
}
