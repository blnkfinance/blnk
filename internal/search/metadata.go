/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package search

import (
	"encoding/json"
	"math"
	"reflect"
	"strconv"
	"strings"

	"github.com/typesense/typesense-go/typesense/api"
)

// coerceMetadataNumbers rewrites every numeric value in meta_data so JSON
// encoding keeps a decimal point. Typesense infers int64 from `2` and float
// from `2.0`; mixed whole and fractional values for the same key otherwise
// drop later documents from the index.
func coerceMetadataNumbers(value interface{}) interface{} {
	if value == nil {
		return nil
	}
	if number, ok := metadataDecimalNumber(value); ok {
		return number
	}

	switch typed := value.(type) {
	case map[string]interface{}:
		for key, child := range typed {
			typed[key] = coerceMetadataNumbers(child)
		}
		return typed
	case []interface{}:
		for i, child := range typed {
			typed[i] = coerceMetadataNumbers(child)
		}
		return typed
	}

	rv := reflect.ValueOf(value)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			return value
		}
		out := make([]interface{}, rv.Len())
		for i := 0; i < rv.Len(); i++ {
			out[i] = coerceMetadataNumbers(rv.Index(i).Interface())
		}
		return out
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return value
		}
		if rv.IsNil() {
			return value
		}
		out := make(map[string]interface{}, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			out[iter.Key().String()] = coerceMetadataNumbers(iter.Value().Interface())
		}
		return out
	default:
		return value
	}
}

func metadataDecimalNumber(value interface{}) (json.Number, bool) {
	switch n := value.(type) {
	case json.Number:
		return decimalJSONNumber(n.String())
	case float64:
		return decimalFromFloat(n, 64)
	case float32:
		return decimalFromFloat(float64(n), 32)
	case int:
		return json.Number(strconv.FormatInt(int64(n), 10) + ".0"), true
	case int8:
		return json.Number(strconv.FormatInt(int64(n), 10) + ".0"), true
	case int16:
		return json.Number(strconv.FormatInt(int64(n), 10) + ".0"), true
	case int32:
		return json.Number(strconv.FormatInt(int64(n), 10) + ".0"), true
	case int64:
		return json.Number(strconv.FormatInt(n, 10) + ".0"), true
	case uint:
		return json.Number(strconv.FormatUint(uint64(n), 10) + ".0"), true
	case uint8:
		return json.Number(strconv.FormatUint(uint64(n), 10) + ".0"), true
	case uint16:
		return json.Number(strconv.FormatUint(uint64(n), 10) + ".0"), true
	case uint32:
		return json.Number(strconv.FormatUint(uint64(n), 10) + ".0"), true
	case uint64:
		return json.Number(strconv.FormatUint(n, 10) + ".0"), true
	default:
		return "", false
	}
}

func decimalFromFloat(n float64, bits int) (json.Number, bool) {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return "", false
	}
	text := strconv.FormatFloat(n, 'f', -1, bits)
	if !strings.Contains(text, ".") {
		text += ".0"
	}
	return json.Number(text), true
}

func decimalJSONNumber(text string) (json.Number, bool) {
	if text == "" {
		return "", false
	}
	if strings.ContainsAny(text, ".eE") {
		return json.Number(text), true
	}
	if _, err := strconv.ParseInt(text, 10, 64); err == nil {
		return json.Number(text + ".0"), true
	}
	if _, err := strconv.ParseUint(text, 10, 64); err == nil {
		return json.Number(text + ".0"), true
	}
	return json.Number(text), true
}

func metadataIntegerFieldMigration(existing []api.Field) []api.Field {
	drop := true
	var changes []api.Field
	for _, field := range existing {
		if !strings.HasPrefix(field.Name, "meta_data.") {
			continue
		}
		nextType := ""
		switch field.Type {
		case "int64":
			nextType = "float"
		case "int64[]":
			nextType = "float[]"
		default:
			continue
		}
		replacement := field
		replacement.Drop = nil
		replacement.Type = nextType
		changes = append(changes, api.Field{Name: field.Name, Drop: &drop}, replacement)
	}
	return changes
}
