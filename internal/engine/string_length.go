package engine

// Keep the interpreter and bound functions on the same NULL, BLOB and Unicode
// rules. Named JSON byte slices retain their text representation via valueText.
func stringLengthValue(value any) any {
	if value == nil {
		return nil
	}
	if blob, ok := value.([]byte); ok {
		return len(blob)
	}
	return stringCharCount(valueText(value))
}

func evalOctetLength(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return octetLength(v), nil
}

// Text that happens to look like hex is still text. BLOB_LENGTH accepts
// hex strings and therefore has different semantics.
func octetLength(v any) any {
	switch x := v.(type) {
	case nil:
		return nil
	case []byte:
		return len(x)
	default:
		return len(valueText(v))
	}
}
