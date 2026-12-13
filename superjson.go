package trpc

import (
	"bytes"
	"database/sql"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// SuperJSONPayload is the wire envelope produced by SuperJSON v2 (`{"json": ..., "meta": ...}`).
type SuperJSONPayload struct {
	JSON any            `json:"json"`
	Meta *SuperJSONMeta `json:"meta,omitempty"`
}

// SuperJSONMeta holds SuperJSON v2 type annotations and version metadata.
type SuperJSONMeta struct {
	Values                any `json:"values,omitempty"`
	ReferentialEqualities any `json:"referentialEqualities,omitempty"`
	V                     int `json:"v,omitempty"`
}

// Undefined represents JavaScript `undefined` in SuperJSON encoding.
type Undefined struct{}

// BigInt wraps *big.Int so it encodes as a SuperJSON `"bigint"` string and
// unmarshals cleanly from either JSON strings or numbers.
type BigInt struct {
	Int *big.Int
}

// BigIntFromInt64 creates a BigInt from an int64.
func BigIntFromInt64(n int64) BigInt {
	return BigInt{Int: big.NewInt(n)}
}

// BigIntFromString parses a base-10 integer string into a BigInt.
func BigIntFromString(s string) (BigInt, error) {
	v, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
	if !ok {
		return BigInt{}, fmt.Errorf("trpc: invalid bigint %q", s)
	}
	return BigInt{Int: v}, nil
}

// String returns the base-10 decimal representation of the BigInt.
func (b BigInt) String() string {
	if b.Int == nil {
		return "0"
	}
	return b.Int.String()
}

// MarshalJSON implements json.Marshaler.
func (b BigInt) MarshalJSON() ([]byte, error) {
	if b.Int == nil {
		return []byte("null"), nil
	}
	return json.Marshal(b.Int.String())
}

// UnmarshalJSON implements json.Unmarshaler (accepts JSON string or number).
func (b *BigInt) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		b.Int = nil
		return nil
	}
	var s string
	if len(trimmed) > 0 && trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
	} else {
		s = string(trimmed)
	}
	v, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
	if !ok {
		return fmt.Errorf("trpc: invalid bigint %q", s)
	}
	b.Int = v
	return nil
}

// RegExp represents a JavaScript RegExp encoded via SuperJSON (`"regexp"`).
type RegExp struct {
	Source string
	Flags  string
}

// String formats RegExp as `/source/flags`.
func (r RegExp) String() string {
	return "/" + r.Source + "/" + r.Flags
}

func parseRegExpString(s string) (RegExp, error) {
	if !strings.HasPrefix(s, "/") {
		return RegExp{}, fmt.Errorf("trpc: invalid superjson regexp %q", s)
	}
	last := strings.LastIndex(s, "/")
	if last <= 0 {
		return RegExp{}, fmt.Errorf("trpc: invalid superjson regexp %q", s)
	}
	return RegExp{Source: s[1:last], Flags: s[last+1:]}, nil
}

// UnmarshalJSON implements json.Unmarshaler for RegExp, accepting either the
// SuperJSON `/source/flags` string representation or a JSON object with
// Source/Flags fields.
func (r *RegExp) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		*r = RegExp{}
		return nil
	}
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		parsed, err := parseRegExpString(s)
		if err != nil {
			return err
		}
		*r = parsed
		return nil
	}
	type rawRegExp struct {
		Source string `json:"Source"`
		Flags  string `json:"Flags"`
	}
	var obj rawRegExp
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return err
	}
	r.Source = obj.Source
	r.Flags = obj.Flags
	return nil
}

// Set represents a JavaScript Set encoded via SuperJSON (`"set"`).
type Set[T any] []T

// superJSONSet is an internal interface to detect Set[T] across arbitrary element types.
type superJSONSet interface {
	superJSONSetSlice() reflect.Value
}

func (s Set[T]) superJSONSetSlice() reflect.Value {
	return reflect.ValueOf([]T(s))
}

// formatJSISO formats a time.Time to match JavaScript's Date.prototype.toISOString():
// `YYYY-MM-DDTHH:mm:ss.sssZ` in UTC.
func formatJSISO(t time.Time) string {
	utc := t.UTC()
	year := utc.Year()
	if year >= 0 && year <= 9999 {
		return utc.Format("2006-01-02T15:04:05.000Z")
	}
	return utc.Format(time.RFC3339Nano)
}

// escapeSuperJSONKey escapes backslashes and dots per SuperJSON v2 pathstringifier.ts (v: 1).
func escapeSuperJSONKey(key string) string {
	if !strings.ContainsAny(key, `\.`) {
		return key
	}
	var b strings.Builder
	b.Grow(len(key) + 4)
	for i := 0; i < len(key); i++ {
		switch key[i] {
		case '\\':
			b.WriteString(`\\`)
		case '.':
			b.WriteString(`\.`)
		default:
			b.WriteByte(key[i])
		}
	}
	return b.String()
}

// parseSuperJSONPath splits a SuperJSON path into segments per pathstringifier.ts.
func parseSuperJSONPath(s string, legacyPaths bool) ([]string, error) {
	var result []string
	var seg strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !legacyPaths && ch == '\\' {
			if i+1 >= len(s) {
				return nil, errors.New("trpc: invalid superjson path trailing backslash")
			}
			next := s[i+1]
			if next == '\\' {
				seg.WriteByte('\\')
				i++
				continue
			} else if next != '.' {
				return nil, fmt.Errorf("trpc: invalid superjson path escape \\%c", next)
			}
		}
		if ch == '\\' && i+1 < len(s) && s[i+1] == '.' {
			seg.WriteByte('.')
			i++
			continue
		}
		if ch == '.' {
			result = append(result, seg.String())
			seg.Reset()
			continue
		}
		seg.WriteByte(ch)
	}
	result = append(result, seg.String())
	return result, nil
}

type visitKey struct {
	ptr    uintptr
	typ    reflect.Type
	length int
}

type marshalErrorValue struct {
	err error
}

func (e marshalErrorValue) MarshalJSON() ([]byte, error) {
	return nil, e.err
}

// EncodeSuperJSON encodes any Go value into a SuperJSON v2 `(jsonVal, meta)` pair.
// When no special types (Date, BigInt, Undefined, Set, RegExp, NaN/Infinity/-0) are present,
// `meta` is nil.
func EncodeSuperJSON(v any) (any, *SuperJSONMeta) {
	seen := make(map[visitKey]bool)
	jsonVal, ann := walkEncode(v, seen)
	if ann == nil {
		return jsonVal, nil
	}
	return jsonVal, &SuperJSONMeta{
		Values: ann,
		V:      1,
	}
}

// MarshalSuperJSON encodes v as a SuperJSON envelope (`{"json":...,"meta":...}`) JSON byte slice.
func MarshalSuperJSON(v any) ([]byte, error) {
	jsonVal, meta := EncodeSuperJSON(v)
	return json.Marshal(SuperJSONPayload{
		JSON: jsonVal,
		Meta: meta,
	})
}

type isZeroer interface {
	IsZero() bool
}

var (
	typeTime          = reflect.TypeOf(time.Time{})
	typeNullTime      = reflect.TypeOf(sql.NullTime{})
	typeBigInt        = reflect.TypeOf(big.Int{})
	typeTrpcBigInt    = reflect.TypeOf(BigInt{})
	typeUndefined     = reflect.TypeOf(Undefined{})
	typeRegExp        = reflect.TypeOf(RegExp{})
	typeRawMessage    = reflect.TypeOf(json.RawMessage{})
	typeJSONNumber    = reflect.TypeOf(json.Number(""))
	typeJSONMarshaler = reflect.TypeOf((*json.Marshaler)(nil)).Elem()
	typeTextMarshaler = reflect.TypeOf((*encoding.TextMarshaler)(nil)).Elem()
	typeSuperJSONSet  = reflect.TypeOf((*superJSONSet)(nil)).Elem()
	typeIsZeroer      = reflect.TypeOf((*isZeroer)(nil)).Elem()
)

// nullableTimeValue detects pgtype.Timestamptz / pgtype.Timestamp / pgtype.Date (without importing pgtype)
// or any type implementing SuperJSONTime() (time.Time, bool).
type superJSONTime interface {
	SuperJSONTime() (time.Time, bool)
}

func extractNullableTime(rv reflect.Value) (time.Time, bool, bool) {
	if st, ok := rv.Interface().(superJSONTime); ok {
		t, valid := st.SuperJSONTime()
		return t, valid, true
	}
	rt := rv.Type()
	if rv.Kind() == reflect.Struct && strings.HasSuffix(rt.PkgPath(), "/pgtype") {
		switch rt.Name() {
		case "Timestamptz", "Timestamp", "Date":
			tf := rv.FieldByName("Time")
			vf := rv.FieldByName("Valid")
			if tf.IsValid() && tf.Type() == typeTime && vf.IsValid() && vf.Kind() == reflect.Bool {
				return tf.Interface().(time.Time), vf.Bool(), true
			}
		}
	}
	return time.Time{}, false, false
}

// walkEncode returns (plainJSONValue, annotation).
// annotation is one of:
//   - nil (no annotations)
//   - []any{"Date"} (leaf annotation)
//   - []any{"set", map[string]any{...}} (container transformation with nested annotations)
//   - map[string]any{"a.b": []any{"Date"}} (flattened object/array nested annotations)
func walkEncode(v any, seen map[visitKey]bool) (any, any) {
	if v == nil {
		return nil, nil
	}
	return walkValue(reflect.ValueOf(v), seen)
}

func walkValue(rv reflect.Value, seen map[visitKey]bool) (any, any) {
	if !rv.IsValid() {
		return nil, nil
	}

	// Unwrap interfaces
	for rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			return nil, nil
		}
		rv = rv.Elem()
	}

	// Handle nil pointers / cycle check on pointers
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, nil
		}
		// Special check for *big.Int before deref
		if rv.Type().Elem() == typeBigInt {
			bi := rv.Interface().(*big.Int)
			if bi == nil {
				return nil, nil
			}
			return bi.String(), []any{"bigint"}
		}
		key := visitKey{ptr: rv.Pointer(), typ: rv.Type()}
		if seen[key] {
			return nil, nil
		}
		seen[key] = true
		defer delete(seen, key)
		return walkValue(rv.Elem(), seen)
	}

	rt := rv.Type()

	// Special value types (checked BEFORE json.Marshaler so time.Time etc. get SuperJSON annotations!)
	switch rt {
	case typeTime:
		t := rv.Interface().(time.Time)
		return formatJSISO(t), []any{"Date"}
	case typeNullTime:
		nt := rv.Interface().(sql.NullTime)
		if !nt.Valid {
			return nil, nil
		}
		return formatJSISO(nt.Time), []any{"Date"}
	case typeBigInt:
		bi := rv.Interface().(big.Int)
		return bi.String(), []any{"bigint"}
	case typeTrpcBigInt:
		bi := rv.Interface().(BigInt)
		if bi.Int == nil {
			return nil, nil
		}
		return bi.Int.String(), []any{"bigint"}
	case typeUndefined:
		return nil, []any{"undefined"}
	case typeRegExp:
		re := rv.Interface().(RegExp)
		return re.String(), []any{"regexp"}
	case typeRawMessage:
		raw := rv.Interface().(json.RawMessage)
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return nil, nil
		}
		// Preserve exact raw JSON without double-decoding when it's already valid JSON
		return json.RawMessage(append([]byte(nil), trimmed...)), nil
	case typeJSONNumber:
		return rv.Interface().(json.Number), nil
	}

	// Check pgtype.Timestamptz / pgtype.Timestamp / pgtype.Date and custom SuperJSONTime providers
	if t, valid, ok := extractNullableTime(rv); ok {
		if !valid {
			return nil, nil
		}
		return formatJSISO(t), []any{"Date"}
	}

	// Check generic Set[T]
	if rt.Implements(typeSuperJSONSet) {
		sliceVal := rv.Interface().(superJSONSet).superJSONSetSlice()
		if sliceVal.IsNil() {
			return []any{}, []any{"set"}
		}
		arr, innerAnn := walkSlice(sliceVal, seen)
		if innerAnn != nil {
			return arr, []any{"set", innerAnn}
		}
		return arr, []any{"set"}
	}

	// Check json.Marshaler (e.g., uuid.UUID, pgtype.Text, pgtype.Int4, pgtype.UUID, custom enums)
	if implementsMarshaler(rv, typeJSONMarshaler) {
		var m json.Marshaler
		if rt.Implements(typeJSONMarshaler) {
			m = rv.Interface().(json.Marshaler)
		} else if rv.CanAddr() {
			m = rv.Addr().Interface().(json.Marshaler)
		} else {
			ptr := reflect.New(rt)
			ptr.Elem().Set(rv)
			m = ptr.Interface().(json.Marshaler)
		}
		b, err := m.MarshalJSON()
		if err != nil {
			return marshalErrorValue{err: &json.MarshalerError{Type: rt, Err: err}}, nil
		}
		trimmed := bytes.TrimSpace(b)
		if len(trimmed) == 0 {
			return marshalErrorValue{err: &json.MarshalerError{Type: rt, Err: errors.New("unexpected end of JSON input")}}, nil
		}
		if bytes.Equal(trimmed, []byte("null")) {
			return nil, nil
		}
		return json.RawMessage(append([]byte(nil), trimmed...)), nil
	}

	// Check encoding.TextMarshaler (e.g., uuid.UUID, netip.Addr)
	if implementsMarshaler(rv, typeTextMarshaler) {
		var m encoding.TextMarshaler
		if rt.Implements(typeTextMarshaler) {
			m = rv.Interface().(encoding.TextMarshaler)
		} else if rv.CanAddr() {
			m = rv.Addr().Interface().(encoding.TextMarshaler)
		} else {
			ptr := reflect.New(rt)
			ptr.Elem().Set(rv)
			m = ptr.Interface().(encoding.TextMarshaler)
		}
		b, err := m.MarshalText()
		if err != nil {
			return marshalErrorValue{err: &json.MarshalerError{Type: rt, Err: err}}, nil
		}
		return string(b), nil
	}

	switch rv.Kind() {
	case reflect.Bool:
		return rv.Bool(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return rv.Uint(), nil
	case reflect.Float32, reflect.Float64:
		f := rv.Float()
		if math.IsNaN(f) {
			return "NaN", []any{"number"}
		}
		if math.IsInf(f, 1) {
			return "Infinity", []any{"number"}
		}
		if math.IsInf(f, -1) {
			return "-Infinity", []any{"number"}
		}
		if f == 0 && math.Signbit(f) {
			return "-0", []any{"number"}
		}
		if rv.Kind() == reflect.Float32 {
			return float32(f), nil
		}
		return f, nil
	case reflect.String:
		return rv.String(), nil

	case reflect.Slice:
		if rv.IsNil() {
			return nil, nil
		}
		// Match encoding/json: []byte encodes as base64 string (json.RawMessage already handled above).
		if rt.Elem().Kind() == reflect.Uint8 {
			return rv.Bytes(), nil
		}
		ptr := rv.Pointer()
		if ptr != 0 && rv.Len() > 0 {
			key := visitKey{ptr: ptr, typ: rt, length: rv.Len()}
			if seen[key] {
				return nil, nil
			}
			seen[key] = true
			defer delete(seen, key)
		}
		return walkSlice(rv, seen)

	case reflect.Array:
		return walkSlice(rv, seen)

	case reflect.Map:
		if rv.IsNil() {
			return nil, nil
		}
		ptr := rv.Pointer()
		if ptr != 0 {
			key := visitKey{ptr: ptr, typ: rt}
			if seen[key] {
				return nil, nil
			}
			seen[key] = true
			defer delete(seen, key)
		}
		return walkMap(rv, seen)

	case reflect.Struct:
		return walkStruct(rv, seen)

	default:
		return rv.Interface(), nil
	}
}

func implementsMarshaler(rv reflect.Value, iface reflect.Type) bool {
	rt := rv.Type()
	if rt.Implements(iface) {
		return true
	}
	if reflect.PointerTo(rt).Implements(iface) {
		return true
	}
	return false
}

func normalizeAnn(m map[string]any) any {
	if len(m) == 0 {
		return nil
	}
	return m
}

func mergeChildAnnotations(inner map[string]any, key string, childAnn any) map[string]any {
	if childAnn == nil {
		return inner
	}
	escaped := escapeSuperJSONKey(key)
	switch a := childAnn.(type) {
	case []any:
		if len(a) == 0 {
			return inner
		}
		if inner == nil {
			inner = make(map[string]any)
		}
		inner[escaped] = a
	case map[string]any:
		if len(a) == 0 {
			return inner
		}
		if inner == nil {
			inner = make(map[string]any)
		}
		for subKey, subVal := range a {
			inner[escaped+"."+subKey] = subVal
		}
	}
	return inner
}

func walkSlice(rv reflect.Value, seen map[visitKey]bool) ([]any, any) {
	n := rv.Len()
	out := make([]any, n)
	var inner map[string]any
	for i := 0; i < n; i++ {
		val, ann := walkValue(rv.Index(i), seen)
		out[i] = val
		if ann != nil {
			inner = mergeChildAnnotations(inner, strconv.Itoa(i), ann)
		}
	}
	return out, normalizeAnn(inner)
}

func walkMap(rv reflect.Value, seen map[visitKey]bool) (any, any) {
	out := make(map[string]any, rv.Len())
	var inner map[string]any
	iter := rv.MapRange()
	for iter.Next() {
		k, err := mapKeyToString(iter.Key())
		if err != nil {
			return marshalErrorValue{err: err}, nil
		}
		if _, exists := out[k]; exists {
			return marshalErrorValue{err: fmt.Errorf("trpc: duplicate serialized map key %q", k)}, nil
		}
		val, ann := walkValue(iter.Value(), seen)
		out[k] = val
		if ann != nil {
			inner = mergeChildAnnotations(inner, k, ann)
		}
	}
	return out, normalizeAnn(inner)
}

func mapKeyToString(kv reflect.Value) (string, error) {
	if kv.Kind() == reflect.String {
		return kv.String(), nil
	}
	if kv.Type().Implements(typeTextMarshaler) {
		if kv.Kind() == reflect.Pointer && kv.IsNil() {
			return "", nil
		}
		b, err := kv.Interface().(encoding.TextMarshaler).MarshalText()
		if err != nil {
			return "", &json.MarshalerError{Type: kv.Type(), Err: err}
		}
		return string(b), nil
	}
	switch kv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(kv.Int(), 10), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return strconv.FormatUint(kv.Uint(), 10), nil
	default:
		return "", &json.UnsupportedTypeError{Type: kv.Type()}
	}
}

type structFieldSpec struct {
	name      string
	index     []int
	omitEmpty bool
	omitZero  bool
	asString  bool
	tagged    bool
	weight    int
}

func collectStructFields(rt reflect.Type) []structFieldSpec {
	type queueItem struct {
		t     reflect.Type
		index []int
	}
	var fields []structFieldSpec
	byName := make(map[string]int) // name -> index in fields (-1 means ambiguous/shadowed)
	visited := make(map[reflect.Type]bool)

	current := []queueItem{{t: rt}}
	count := map[reflect.Type]int{rt: 1}

	for len(current) > 0 {
		var next []queueItem
		nextCount := make(map[reflect.Type]int)
		levelCounts := make(map[string]int)
		levelTaggedCounts := make(map[string]int)
		var levelFields []structFieldSpec

		for _, item := range current {
			if visited[item.t] {
				continue
			}
			visited[item.t] = true

			itemWeight := count[item.t]
			if itemWeight < 1 {
				itemWeight = 1
			}

			for i := 0; i < item.t.NumField(); i++ {
				sf := item.t.Field(i)
				isUnexported := sf.PkgPath != ""
				if sf.Anonymous {
					ft := sf.Type
					if ft.Kind() == reflect.Pointer {
						ft = ft.Elem()
					}
					if isUnexported && ft.Kind() != reflect.Struct {
						continue
					}
				} else if isUnexported {
					continue
				}

				tag := sf.Tag.Get("json")
				if tag == "-" {
					continue
				}
				name, opts := parseJSONTag(tag)
				tagged := name != ""

				idx := make([]int, len(item.index)+1)
				copy(idx, item.index)
				idx[len(item.index)] = i

				ft := sf.Type
				if ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if name == "" && sf.Anonymous && ft.Kind() == reflect.Struct &&
					ft != typeTime && !sf.Type.Implements(typeJSONMarshaler) {
					if !visited[ft] {
						if nextCount[ft] == 0 {
							next = append(next, queueItem{t: ft, index: idx})
						}
						nextCount[ft] += itemWeight
					}
					continue
				}

				if name == "" {
					name = sf.Name
				}

				spec := structFieldSpec{
					name:      name,
					index:     idx,
					omitEmpty: opts.omitEmpty,
					omitZero:  opts.omitZero,
					asString:  opts.asString,
					tagged:    tagged,
					weight:    itemWeight,
				}
				levelCounts[name] += itemWeight
				if tagged {
					levelTaggedCounts[name] += itemWeight
				}
				levelFields = append(levelFields, spec)
			}
		}

		// Apply Go encoding/json shadowing rules per depth level
		for _, spec := range levelFields {
			if _, exists := byName[spec.name]; exists {
				continue
			}
			if levelCounts[spec.name] > 1 {
				// Ambiguous unless exactly one occurrence at this depth is explicitly tagged.
				if levelTaggedCounts[spec.name] == 1 {
					if spec.tagged && spec.weight == 1 {
						byName[spec.name] = len(fields)
						fields = append(fields, spec)
					}
				} else {
					// Ambiguous fields at this depth are dropped and shadow any deeper embedded fields.
					byName[spec.name] = -1
				}
				continue
			}
			byName[spec.name] = len(fields)
			fields = append(fields, spec)
		}

		current = next
		count = nextCount
	}
	return fields
}

type jsonTagOpts struct {
	omitEmpty bool
	omitZero  bool
	asString  bool
}

func parseJSONTag(tag string) (string, jsonTagOpts) {
	if tag == "" {
		return "", jsonTagOpts{}
	}
	parts := strings.Split(tag, ",")
	name := parts[0]
	var opts jsonTagOpts
	for _, opt := range parts[1:] {
		switch opt {
		case "omitempty":
			opts.omitEmpty = true
		case "omitzero":
			opts.omitZero = true
		case "string":
			opts.asString = true
		}
	}
	return name, opts
}

func isEmptyValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	}
	return false
}

func fieldByIndexSafe(rv reflect.Value, index []int) (reflect.Value, bool) {
	cur := rv
	for _, i := range index {
		if cur.Kind() == reflect.Pointer {
			if cur.IsNil() {
				return reflect.Value{}, false
			}
			cur = cur.Elem()
		}
		cur = cur.Field(i)
	}
	return cur, true
}

func isZeroValue(v reflect.Value) bool {
	if !v.IsValid() {
		return true
	}
	rt := v.Type()
	if rt.Implements(typeIsZeroer) {
		if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
			return true
		}
		return v.Interface().(isZeroer).IsZero()
	}
	if reflect.PointerTo(rt).Implements(typeIsZeroer) {
		if v.CanAddr() {
			return v.Addr().Interface().(isZeroer).IsZero()
		}
		ptr := reflect.New(rt)
		ptr.Elem().Set(v)
		return ptr.Interface().(isZeroer).IsZero()
	}
	return v.IsZero()
}

func walkStruct(rv reflect.Value, seen map[visitKey]bool) (map[string]any, any) {
	specs := collectStructFields(rv.Type())
	out := make(map[string]any, len(specs))
	var inner map[string]any

	for _, spec := range specs {
		fv, ok := fieldByIndexSafe(rv, spec.index)
		if !ok {
			continue
		}
		if spec.omitEmpty && isEmptyValue(fv) {
			continue
		}
		if spec.omitZero && isZeroValue(fv) {
			continue
		}
		val, ann := walkValue(fv, seen)
		if spec.asString && ann == nil && val != nil {
			val = formatAsJSONString(val)
		}
		out[spec.name] = val
		if ann != nil {
			inner = mergeChildAnnotations(inner, spec.name, ann)
		}
	}
	return out, normalizeAnn(inner)
}

func formatAsJSONString(v any) any {
	switch x := v.(type) {
	case bool, int64, uint64, float32, float64, string, json.Number:
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return v
	default:
		return v
	}
}

func decodeSingleJSON(trimmed []byte) (any, error) {
	var top any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&top); err != nil {
		return nil, err
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("trpc: trailing data after JSON value")
		}
		return nil, err
	}
	return top, nil
}

// DecodeSuperJSON decodes a SuperJSON JSON payload (`{"json": ..., "meta": ...}`)
// into Go values:
//   - `"Date"` -> `time.Time`
//   - `"bigint"` -> `*big.Int`
//   - `"undefined"` -> `nil` (or removed from parent map)
//   - `"number"` -> `float64` (`NaN`, `+Inf`, `-Inf`, `-0`)
//   - `"regexp"` -> `RegExp`
//   - `"set"` -> `[]any`
//   - `"map"` -> `map[string]any` (when keys are strings) or `[][]any`
//
// If the input is not a SuperJSON envelope (no `"json"` key), it decodes plain JSON.
func DecodeSuperJSON(raw []byte) (any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil
	}
	top, err := decodeSingleJSON(trimmed)
	if err != nil {
		return nil, err
	}
	return decodeSuperJSONValue(top, true)
}

// decodeSuperJSONValue applies SuperJSON deserialization to a parsed JSON value.
// When convertRichTypes is true, `"Date"` becomes `time.Time` and `"bigint"` becomes `*big.Int`.
// When convertRichTypes is false (for json.Unmarshal into Go structs), `"Date"` stays ISO string
// and `"bigint"` stays string/number while `"undefined"` entries are pruned and `"referentialEqualities"` are applied.
func decodeSuperJSONValue(top any, convertRichTypes bool) (any, error) {
	maybeNormalize := func(v any) any {
		if convertRichTypes {
			return normalizeNumbers(v)
		}
		return v
	}

	obj, isObj := top.(map[string]any)
	if !isObj {
		return maybeNormalize(top), nil
	}
	jsonPart, hasJSON := obj["json"]
	if !hasJSON {
		return maybeNormalize(top), nil
	}
	// Only treat as SuperJSON envelope if keys are a subset of {"json", "meta"}.
	for k := range obj {
		if k != "json" && k != "meta" {
			return maybeNormalize(top), nil
		}
	}

	result := maybeNormalize(jsonPart)
	metaRaw, hasMeta := obj["meta"]
	if !hasMeta || metaRaw == nil {
		return result, nil
	}
	metaMap, ok := metaRaw.(map[string]any)
	if !ok {
		return result, nil
	}

	version := 0
	if vRaw, ok := metaMap["v"]; ok {
		switch vn := vRaw.(type) {
		case json.Number:
			if i, err := vn.Int64(); err == nil {
				version = int(i)
			}
		case float64:
			version = int(vn)
		}
	}
	legacyPaths := version < 1

	if values, ok := metaMap["values"]; ok && values != nil {
		var err error
		result, err = applyValueAnnotations(result, values, legacyPaths, convertRichTypes)
		if err != nil {
			return nil, err
		}
	}

	if refEq, ok := metaMap["referentialEqualities"]; ok && refEq != nil {
		var err error
		result, err = applyReferentialEqualities(result, refEq, legacyPaths)
		if err != nil {
			return nil, err
		}
	}

	return result, nil
}

// UnmarshalSuperJSON decodes a SuperJSON envelope directly into a Go struct or value `dst`.
// If the SuperJSON payload represents `undefined` or `null`, dst is left unmodified and nil is returned.
func UnmarshalSuperJSON(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	top, err := decodeSingleJSON(trimmed)
	if err != nil {
		return err
	}
	plain, err := decodeSuperJSONValue(top, false)
	if err != nil {
		return err
	}
	if plain == nil {
		return nil
	}
	// Re-marshal normalized JSON and unmarshal into dst so Go's json tags,
	// time.Time RFC3339 parsing, BigInt.UnmarshalJSON, pointers, etc. all work natively.
	b, err := json.Marshal(plain)
	if err != nil {
		return err
	}
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return nil
	}
	return json.Unmarshal(b, dst)
}

func normalizeNumbers(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		if u, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return u
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeNumbers(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeNumbers(val)
		}
		return out
	default:
		return v
	}
}

func applyValueAnnotations(plain any, tree any, legacyPaths bool, convertRichTypes bool) (any, error) {
	var walk func(node any, origin []string) error
	walk = func(node any, origin []string) error {
		if node == nil {
			return nil
		}
		switch n := node.(type) {
		case map[string]any:
			for k, subtree := range n {
				segs, err := parseSuperJSONPath(k, legacyPaths)
				if err != nil {
					return err
				}
				nextOrigin := make([]string, len(origin)+len(segs))
				copy(nextOrigin, origin)
				copy(nextOrigin[len(origin):], segs)
				if err := walk(subtree, nextOrigin); err != nil {
					return err
				}
			}
			return nil
		case []any:
			if len(n) == 0 {
				return nil
			}
			nodeType := n[0]
			if len(n) > 1 && n[1] != nil {
				if children, ok := n[1].(map[string]any); ok {
					for k, child := range children {
						segs, err := parseSuperJSONPath(k, legacyPaths)
						if err != nil {
							return err
						}
						nextOrigin := make([]string, len(origin)+len(segs))
						copy(nextOrigin, origin)
						copy(nextOrigin[len(origin):], segs)
						if err := walk(child, nextOrigin); err != nil {
							return err
						}
					}
				}
			}
			var err error
			plain, err = setDeep(plain, origin, func(cur any) (any, bool, error) {
				return untransformSuperJSONValue(cur, nodeType, convertRichTypes)
			})
			return err
		default:
			return nil
		}
	}

	if err := walk(tree, nil); err != nil {
		return nil, err
	}
	return plain, nil
}

// untransformSuperJSONValue converts a JSON leaf according to its SuperJSON annotation.
// The second return value (deleteKey) is true when the value is JS `undefined` and should be removed from objects.
func untransformSuperJSONValue(val any, ann any, convertRichTypes bool) (any, bool, error) {
	typeName, ok := ann.(string)
	if !ok {
		// Composite types like ["typed-array", "Uint8Array"]
		return val, false, nil
	}

	switch typeName {
	case "undefined":
		return nil, true, nil
	case "Date":
		if !convertRichTypes {
			// Keep ISO string so encoding/json unmarshals it straight into time.Time / *time.Time!
			return val, false, nil
		}
		s, ok := val.(string)
		if !ok {
			return val, false, nil
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t, false, nil
		}
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			return t, false, nil
		}
		return val, false, nil
	case "bigint":
		if !convertRichTypes {
			if s, ok := val.(string); ok {
				if _, ok := new(big.Int).SetString(strings.TrimSpace(s), 10); ok {
					return json.Number(strings.TrimSpace(s)), false, nil
				}
			}
			return val, false, nil
		}
		switch s := val.(type) {
		case string:
			bi, ok := new(big.Int).SetString(strings.TrimSpace(s), 10)
			if !ok {
				return nil, false, fmt.Errorf("trpc: invalid superjson bigint %q", s)
			}
			return bi, false, nil
		case int64:
			return big.NewInt(s), false, nil
		default:
			return val, false, nil
		}
	case "number":
		s, ok := val.(string)
		if !ok {
			return val, false, nil
		}
		if !convertRichTypes {
			switch s {
			case "-0":
				return math.Copysign(0, -1), false, nil
			case "NaN", "Infinity", "-Infinity":
				return nil, false, fmt.Errorf("trpc: superjson non-finite number %q cannot be unmarshaled via JSON", s)
			default:
				return val, false, nil
			}
		}
		switch s {
		case "NaN":
			return math.NaN(), false, nil
		case "Infinity":
			return math.Inf(1), false, nil
		case "-Infinity":
			return math.Inf(-1), false, nil
		case "-0":
			return math.Copysign(0, -1), false, nil
		default:
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return f, false, nil
			}
			return val, false, nil
		}
	case "regexp":
		s, ok := val.(string)
		if !ok {
			return val, false, nil
		}
		parsed, err := parseRegExpString(s)
		if err != nil {
			return nil, false, err
		}
		if !convertRichTypes {
			return s, false, nil
		}
		return parsed, false, nil
	case "set":
		return val, false, nil
	case "map":
		entries, ok := val.([]any)
		if !ok {
			return val, false, nil
		}
		allStringKeys := true
		m := make(map[string]any, len(entries))
		for _, item := range entries {
			pair, ok := item.([]any)
			if !ok || len(pair) != 2 {
				allStringKeys = false
				break
			}
			ks, ok := pair[0].(string)
			if !ok {
				allStringKeys = false
				break
			}
			m[ks] = pair[1]
		}
		if allStringKeys {
			return m, false, nil
		}
		return val, false, nil
	default:
		return val, false, nil
	}
}

func setDeep(root any, path []string, mapper func(any) (any, bool, error)) (any, error) {
	if len(path) == 0 {
		v, _, err := mapper(root)
		return v, err
	}
	if root == nil {
		return nil, nil
	}
	cur := root
	for i := 0; i < len(path)-1; i++ {
		seg := path[i]
		switch c := cur.(type) {
		case map[string]any:
			next, exists := c[seg]
			if !exists {
				return root, nil
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(c) {
				return root, nil
			}
			cur = c[idx]
		default:
			return root, nil
		}
	}
	last := path[len(path)-1]
	switch c := cur.(type) {
	case map[string]any:
		old, exists := c[last]
		if !exists {
			return root, nil
		}
		nv, del, err := mapper(old)
		if err != nil {
			return nil, err
		}
		if del {
			delete(c, last)
		} else {
			c[last] = nv
		}
	case []any:
		idx, err := strconv.Atoi(last)
		if err != nil || idx < 0 || idx >= len(c) {
			return root, nil
		}
		nv, _, err := mapper(c[idx])
		if err != nil {
			return nil, err
		}
		c[idx] = nv
	}
	return root, nil
}

func getDeep(root any, path []string) (any, bool) {
	cur := root
	for _, seg := range path {
		switch c := cur.(type) {
		case map[string]any:
			next, ok := c[seg]
			if !ok {
				return nil, false
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(c) {
				return nil, false
			}
			cur = c[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

const (
	maxSuperJSONRefTargets    = 10000    // maximum referentialEqualities target assignments
	maxSuperJSONExpandedNodes = 100000   // maximum expanded graph nodes after referentialEqualities
	maxSuperJSONExpandedBytes = 16 << 20 // 16 MiB cap on estimated expanded JSON byte size
)

func applyReferentialEqualities(plain any, refEq any, legacyPaths bool) (any, error) {
	targetCount := 0
	recordTarget := func() error {
		targetCount++
		if targetCount > maxSuperJSONRefTargets {
			return errors.New("trpc: superjson referentialEqualities exceeds maximum target count")
		}
		return nil
	}

	applyMap := func(m map[string]any) error {
		for repPathStr, targetsRaw := range m {
			repPath, err := parseSuperJSONPath(repPathStr, legacyPaths)
			if err != nil {
				return err
			}
			targetVal, ok := getDeep(plain, repPath)
			if !ok {
				continue
			}
			targets, ok := targetsRaw.([]any)
			if !ok {
				continue
			}
			for _, t := range targets {
				ts, ok := t.(string)
				if !ok {
					continue
				}
				if err := recordTarget(); err != nil {
					return err
				}
				tp, err := parseSuperJSONPath(ts, legacyPaths)
				if err != nil {
					return err
				}
				plain, err = setDeep(plain, tp, func(_ any) (any, bool, error) {
					return targetVal, false, nil
				})
				if err != nil {
					return err
				}
			}
		}
		return nil
	}

	switch r := refEq.(type) {
	case map[string]any:
		if err := applyMap(r); err != nil {
			return nil, err
		}
	case []any:
		if len(r) > 0 {
			if rootTargets, ok := r[0].([]any); ok {
				for _, t := range rootTargets {
					if ts, ok := t.(string); ok {
						if err := recordTarget(); err != nil {
							return nil, err
						}
						tp, err := parseSuperJSONPath(ts, legacyPaths)
						if err != nil {
							return nil, err
						}
						plain, err = setDeep(plain, tp, func(_ any) (any, bool, error) {
							return plain, false, nil
						})
						if err != nil {
							return nil, err
						}
					}
				}
			}
		}
		if len(r) > 1 {
			if other, ok := r[1].(map[string]any); ok {
				if err := applyMap(other); err != nil {
					return nil, err
				}
			}
		}
	}

	if err := validateExpandedGraph(plain, maxSuperJSONExpandedNodes, maxSuperJSONExpandedBytes); err != nil {
		return nil, err
	}
	return plain, nil
}

type graphNodeKey struct {
	ptr    uintptr
	kind   reflect.Kind
	length int
}

type graphCost struct {
	nodes int64
	bytes int64
}

func satAdd(a, b, limit int64) int64 {
	if a >= limit || b >= limit || a > limit-b {
		return limit
	}
	return a + b
}

// validateExpandedGraph performs an O(V+E) identity-aware memoized DFS with cycle detection
// and saturating cost arithmetic to reject cyclic graphs and exponential DAG / string amplification
// bombs before they reach json.Marshal or application handlers.
func validateExpandedGraph(root any, maxNodes, maxBytes int64) error {
	visiting := make(map[graphNodeKey]bool)
	memo := make(map[graphNodeKey]graphCost)
	nodeCap := maxNodes + 1
	byteCap := maxBytes + 1

	var walk func(v any) (graphCost, error)
	walk = func(v any) (graphCost, error) {
		switch x := v.(type) {
		case map[string]any:
			key := graphNodeKey{ptr: reflect.ValueOf(x).Pointer(), kind: reflect.Map}
			if visiting[key] {
				return graphCost{}, errors.New("trpc: superjson referential equality creates a cycle")
			}
			if cached, ok := memo[key]; ok {
				return cached, nil
			}
			visiting[key] = true
			cost := graphCost{nodes: 1, bytes: 2}
			for k, val := range x {
				childCost, err := walk(val)
				if err != nil {
					return graphCost{}, err
				}
				cost.nodes = satAdd(cost.nodes, childCost.nodes, nodeCap)
				cost.bytes = satAdd(cost.bytes, int64(len(k))+4, byteCap)
				cost.bytes = satAdd(cost.bytes, childCost.bytes, byteCap)
				if cost.nodes > maxNodes || cost.bytes > maxBytes {
					return graphCost{}, errors.New("trpc: superjson referential equality exceeds expansion limit")
				}
			}
			delete(visiting, key)
			memo[key] = cost
			return cost, nil

		case []any:
			if len(x) == 0 {
				return graphCost{nodes: 1, bytes: 2}, nil
			}
			key := graphNodeKey{ptr: reflect.ValueOf(x).Pointer(), kind: reflect.Slice, length: len(x)}
			if visiting[key] {
				return graphCost{}, errors.New("trpc: superjson referential equality creates a cycle")
			}
			if cached, ok := memo[key]; ok {
				return cached, nil
			}
			visiting[key] = true
			cost := graphCost{nodes: 1, bytes: 2}
			for _, elem := range x {
				childCost, err := walk(elem)
				if err != nil {
					return graphCost{}, err
				}
				cost.nodes = satAdd(cost.nodes, childCost.nodes, nodeCap)
				cost.bytes = satAdd(cost.bytes, satAdd(childCost.bytes, 1, byteCap), byteCap)
				if cost.nodes > maxNodes || cost.bytes > maxBytes {
					return graphCost{}, errors.New("trpc: superjson referential equality exceeds expansion limit")
				}
			}
			delete(visiting, key)
			memo[key] = cost
			return cost, nil

		case string:
			return graphCost{nodes: 1, bytes: satAdd(int64(len(x)), 2, byteCap)}, nil
		case json.Number:
			return graphCost{nodes: 1, bytes: int64(len(x))}, nil
		case *big.Int:
			if x == nil {
				return graphCost{nodes: 1, bytes: 4}, nil
			}
			return graphCost{nodes: 1, bytes: satAdd(int64(x.BitLen()/3), 4, byteCap)}, nil
		case time.Time:
			return graphCost{nodes: 1, bytes: 26}, nil
		default:
			return graphCost{nodes: 1, bytes: 8}, nil
		}
	}

	cost, err := walk(root)
	if err != nil {
		return err
	}
	if cost.nodes > maxNodes || cost.bytes > maxBytes {
		return errors.New("trpc: superjson referential equality exceeds expansion limit")
	}
	return nil
}
