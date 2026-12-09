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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRefundReference(t *testing.T) {
	const original = "txn_abc123"
	assert.Equal(t, "txn_abc123_refund", RefundReference(original))
	assert.Equal(t, original+RefundReferenceSuffix, RefundReference(original))
}

func TestRefundAttemptReference(t *testing.T) {
	const original = "txn_abc123"
	assert.Equal(t, RefundReference(original), RefundAttemptReference(original, 0))
	assert.Equal(t, RefundReference(original), RefundAttemptReference(original, 1), "the first attempt keeps the canonical reference")
	assert.Equal(t, "txn_abc123_refund_2", RefundAttemptReference(original, 2))
	assert.Equal(t, "txn_abc123_refund_11", RefundAttemptReference(original, 11))
}

func TestIsRefundReference(t *testing.T) {
	const original = "txn_abc123"
	for _, ref := range []string{"txn_abc123_refund", "txn_abc123_refund_2", "txn_abc123_refund_40"} {
		assert.True(t, IsRefundReference(original, ref), ref)
	}
	for _, ref := range []string{
		"", "txn_abc123", "txn_abc123_refund_", "txn_abc123_refund_q", "txn_abc123_refund_2_q",
		"txn_abc123_refunds", "txn_abc123_refund_2x", "txn_other_refund", "x_txn_abc123_refund",
	} {
		assert.False(t, IsRefundReference(original, ref), ref)
	}
	assert.False(t, IsRefundReference("", "_refund"), "a refund needs an original")
}
