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

package model

import (
	"strconv"
	"strings"
)

// RefundReferenceSuffix is appended to the original transaction id to form
// the refund transaction's reference (see docs.blnkfinance.com/reference/refund-transaction).
const RefundReferenceSuffix = "_refund"

// RefundReference returns the canonical reference for a refund of originalTransactionID.
func RefundReference(originalTransactionID string) string {
	return originalTransactionID + RefundReferenceSuffix
}

// RefundAttemptReference returns the reference for the given attempt (counting
// from 1) to refund originalTransactionID. The first attempt uses the canonical
// RefundReference. References are unique, so a later attempt, made after
// earlier ones were rejected, takes a numbered one: "<id>_refund_2", "<id>_refund_3".
func RefundAttemptReference(originalTransactionID string, attempt int) string {
	if attempt <= 1 {
		return RefundReference(originalTransactionID)
	}
	return RefundReference(originalTransactionID) + "_" + strconv.Itoa(attempt)
}

// IsRefundReference reports whether reference was given to an attempt to refund
// originalTransactionID by RefundAttemptReference.
func IsRefundReference(originalTransactionID, reference string) bool {
	if originalTransactionID == "" {
		return false
	}
	canonical := RefundReference(originalTransactionID)
	if reference == canonical {
		return true
	}
	attempt, ok := strings.CutPrefix(reference, canonical+"_")
	if !ok || attempt == "" {
		return false
	}
	for _, c := range attempt {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
