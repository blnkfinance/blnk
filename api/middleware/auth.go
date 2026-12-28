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

package middleware

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/gin-gonic/gin"
	"github.com/sirupsen/logrus"
	typesenseapi "github.com/typesense/typesense-go/typesense/api"
)

const (
	KeyHeader = "X-Blnk-Key"
)

// abortWithCode writes the standard dual error payload (legacy flat "error"
// string + structured "error_detail") and aborts the request. The status is
// resolved from the error-code catalog.
func abortWithCode(c *gin.Context, code apierror.ErrorCode, message string) {
	resp := apierror.NewErrorResponse(code, message, nil)
	c.AbortWithStatusJSON(apierror.StatusForCode(resp.Error.Code), gin.H{
		"error":        message,
		"error_detail": resp.Error,
	})
}

// pathToResource maps URL paths to their corresponding resource types.
// This is used by the authentication middleware to determine the required permissions.
var pathToResource = map[string]Resource{
	"ledgers":            ResourceLedgers,
	"balances":           ResourceBalances,
	"balances-snapshots": ResourceBalances,
	"accounts":           ResourceAccounts,
	"identities":         ResourceIdentities,
	"transactions":       ResourceTransactions,
	"balance-monitors":   ResourceBalanceMonitors,
	"hooks":              ResourceHooks,
	"api-keys":           ResourceAPIKeys,
	"search":             ResourceSearch,
	"reconciliation":     ResourceReconciliation,
	"metadata":           ResourceMetadata,
	"backup":             ResourceBackup,
	"backup-s3":          ResourceBackup,
}

// readQueryPaths are POST endpoints that only read data; they accept :read or :write scopes.
var readQueryPaths = map[string]bool{
	"/ledgers/filter":      true,
	"/balances/filter":     true,
	"/accounts/filter":     true,
	"/identities/filter":   true,
	"/transactions/filter": true,
	"/multi-search":        true,
}

func isReadQueryPath(path string) bool {
	if readQueryPaths[path] {
		return true
	}
	_, ok := searchCollectionFromPath(path)
	return ok
}

// searchCollections is the allowlist of Typesense collections a search request
// may query. The value is the resource whose read scope is required.
// "reconciliations" is the indexed name; its scope is reconciliation:read.
var searchCollections = map[string]Resource{
	"ledgers":         ResourceLedgers,
	"balances":        ResourceBalances,
	"transactions":    ResourceTransactions,
	"identities":      ResourceIdentities,
	"reconciliations": ResourceReconciliation,
}

type authzFailure struct {
	code    apierror.ErrorCode
	message string
}

func missingIncludeReadPermission(route string, includes []string, scopes []string) Resource {
	if route != "/balances/:id" && route != "/accounts/:id" {
		return ""
	}

	for _, include := range includes {
		var resource Resource
		switch include {
		case "identity":
			resource = ResourceIdentities
		case "ledger":
			resource = ResourceLedgers
		case "balance":
			if route != "/accounts/:id" {
				continue
			}
			resource = ResourceBalances
		default:
			continue
		}

		if !HasPermission(scopes, resource, http.MethodGet) {
			return resource
		}
	}
	return ""
}

func searchCollectionFromPath(path string) (string, bool) {
	collection, ok := strings.CutPrefix(path, "/search/")
	if !ok || collection == "" || collection == "reindex" || strings.Contains(collection, "/") {
		return "", false
	}
	return collection, true
}

func authorizeCollectionRead(scopes []string, collection string) *authzFailure {
	resource, ok := searchCollections[collection]
	if !ok {
		return &authzFailure{
			code:    apierror.ErrAuthInsufficientPermissions,
			message: "Insufficient permissions for this search collection",
		}
	}
	if !HasPermission(scopes, resource, http.MethodGet) {
		return &authzFailure{
			code:    apierror.ErrAuthInsufficientPermissions,
			message: "Insufficient permissions for " + string(resource) + ":" + string(ActionRead),
		}
	}
	return nil
}

// authorizeSearchCollections requires the resource read scope for every
// collection a search request would forward to Typesense. search:read alone
// is not enough, and collection names outside the allowlist are rejected.
func authorizeSearchCollections(c *gin.Context, scopes []string) *authzFailure {
	if c.Request == nil || c.Request.URL == nil {
		return &authzFailure{code: apierror.ErrGenInternal, message: "Invalid request"}
	}

	if collection, ok := searchCollectionFromPath(c.Request.URL.Path); ok {
		return authorizeCollectionRead(scopes, collection)
	}

	if c.Request.URL.Path == "/multi-search" && c.Request.Method == http.MethodPost {
		return authorizeMultiSearch(c, scopes)
	}

	return nil
}

func authorizeMultiSearch(c *gin.Context, scopes []string) *authzFailure {
	if c.Request.Body == nil {
		return &authzFailure{code: apierror.ErrGenMalformedRequest, message: "Invalid multi-search request"}
	}

	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return &authzFailure{code: apierror.ErrGenMalformedRequest, message: "Invalid multi-search request"}
	}
	c.Request.Body = io.NopCloser(bytes.NewBuffer(body))

	var params typesenseapi.MultiSearchSearchesParameter
	if err := json.Unmarshal(body, &params); err != nil || len(params.Searches) == 0 {
		return &authzFailure{code: apierror.ErrGenMalformedRequest, message: "Invalid multi-search request"}
	}

	for _, search := range params.Searches {
		if failure := authorizeCollectionRead(scopes, search.Collection); failure != nil {
			return failure
		}
	}
	return nil
}

// AuthMiddleware handles authentication and authorization for API routes.
// It supports both master key and API key authentication using the X-Blnk-Key header.
type AuthMiddleware struct {
	service *blnk.Blnk
}

// NewAuthMiddleware creates a new instance of AuthMiddleware.
//
// Parameters:
// - blnk: The Blnk service used to validate API keys.
//
// Returns:
// - *AuthMiddleware: A new instance of the authentication middleware.
func NewAuthMiddleware(blnk *blnk.Blnk) *AuthMiddleware {
	return &AuthMiddleware{service: blnk}
}

// getResourceFromPath determines the resource type from the URL path.
//
// Parameters:
// - path: The URL path to analyze.
//
// Returns:
// - Resource: The determined resource type, or empty string if not found.
func getResourceFromPath(path string) Resource {
	// Remove leading slash and get first path segment
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) == 0 {
		return ""
	}

	// Special case for mocked-account
	if parts[0] == "mocked-account" {
		return ResourceAccounts
	}

	// Special case for multi-search
	if parts[0] == "multi-search" {
		return ResourceSearch
	}

	if parts[0] == "refund-transaction" {
		return ResourceTransactions
	}

	// Treat paths like /entity-id/metadata as the metadata resource.
	if parts[len(parts)-1] == "metadata" {
		return ResourceMetadata
	}

	// Check if the path segment maps to a known resource
	if resource, ok := pathToResource[parts[0]]; ok {
		return resource
	}

	return ""
}

// injectAPIKeyToMetadata modifies the request body to include the API key ID in the meta_data.
// This function reads the request body, adds or updates the meta_data field, and sets the modified
// body back to the request.
//
// Parameters:
// - c: The Gin context containing the request.
// - apiKeyID: The API key ID to inject into the metadata.
//
// Returns:
// - error: An error if the body processing fails.
func injectAPIKeyToMetadata(c *gin.Context, apiKeyID string) error {
	// Only proceed if this is a POST request
	if c.Request.Method != "POST" {
		return nil
	}

	// Check if the request body is nil
	if c.Request.Body == nil {
		return nil
	}

	// Read the request body
	bodyBytes, err := io.ReadAll(c.Request.Body)
	if err != nil {
		return err
	}
	_ = c.Request.Body.Close()

	// Parse the request body as JSON
	var bodyMap map[string]interface{}
	if err := json.Unmarshal(bodyBytes, &bodyMap); err != nil {
		// If not valid JSON, restore the original body and continue
		c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
		return err
	}
	if bodyMap == nil {
		// JSON "null" unmarshals with a nil error and a nil map; restore the
		// original body so downstream binding can reject it cleanly.
		c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
		return nil
	}

	if c.Request.URL != nil && c.Request.URL.Path == "/transactions/bulk" {
		txns, ok := bodyMap["transactions"].([]interface{})
		if ok {
			for _, item := range txns {
				txnMap, ok := item.(map[string]interface{})
				if !ok || txnMap == nil {
					continue
				}
				stampAPIKeyMetadata(txnMap, apiKeyID)
			}
		}
	} else {
		stampAPIKeyMetadata(bodyMap, apiKeyID)
	}

	// Convert back to JSON
	modifiedBody, err := json.Marshal(bodyMap)
	if err != nil {
		// If marshaling fails, restore the original body and continue
		c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
		return err
	}

	// Set the modified body back to the request
	c.Request.Body = io.NopCloser(bytes.NewBuffer(modifiedBody))
	c.Request.ContentLength = int64(len(modifiedBody))

	return nil
}

func stampAPIKeyMetadata(target map[string]interface{}, apiKeyID string) {
	metaData, ok := target["meta_data"].(map[string]interface{})
	if !ok || metaData == nil {
		metaData = make(map[string]interface{})
	}
	metaData["BLNK_GENERATED_BY"] = apiKeyID
	target["meta_data"] = metaData
}

func shouldInjectAPIKeyMetadata(c *gin.Context, resource Resource) bool {
	if c.Request == nil || c.Request.Method != http.MethodPost || c.Request.Body == nil {
		return false
	}
	if resource == ResourceMetadata {
		return false
	}
	if c.Request.URL != nil && isReadQueryPath(c.Request.URL.Path) {
		return false
	}
	if strings.HasPrefix(c.GetHeader("Content-Type"), "multipart/form-data") {
		return false
	}
	return true
}

// Authenticate returns a middleware function that handles authentication and authorization for all routes.
// It checks for the X-Blnk-Key header and validates it against either the master key or API keys.
// For API keys, it verifies the key's validity and checks permissions based on the resource and HTTP method.
// For POST requests with API keys, it injects the API key ID into the metadata of the request body.
//
// Returns:
// - gin.HandlerFunc: A middleware function that performs the authentication.
//
// Responses:
// - 200 OK: When authentication succeeds.
// - 401 Unauthorized: When the API key is missing or invalid.
// - 403 Forbidden: When the API key lacks sufficient permissions.
func (m *AuthMiddleware) Authenticate() gin.HandlerFunc {
	return func(c *gin.Context) {
		// Skip auth for root path
		if c.Request != nil && c.Request.URL != nil && c.Request.URL.Path == "/" {
			c.Next()
			return
		}

		// Skip auth for health endpoint (server health check only)
		if c.Request != nil && c.Request.URL != nil && c.Request.URL.Path == "/health" {
			c.Next()
			return
		}

		// Skip X-Blnk-Key auth for metrics endpoint, it uses its own bearer token auth
		if c.Request != nil && c.Request.URL != nil && c.Request.URL.Path == "/metrics" {
			c.Next()
			return
		}

		// Check if secure mode is enabled
		conf, err := config.Fetch()
		if err == nil && conf != nil && !conf.Server.Secure {
			// Skip authentication when secure mode is disabled
			c.Next()
			return
		}

		key := extractKey(c)
		if key == "" {
			abortWithCode(c, apierror.ErrAuthMissingAPIKey, "Authentication required. Use X-Blnk-Key header")
			return
		}

		// First check if it's the master key
		if err == nil && conf != nil && conf.Server.SecretKey != "" &&
			subtle.ConstantTimeCompare([]byte(conf.Server.SecretKey), []byte(key)) == 1 {
			// Master key has all permissions
			c.Set("isMasterKey", true)
			c.Next()
			return
		}

		// If not master key, try API key authentication
		apiKey, err := m.service.GetAPIKeyByKey(c.Request.Context(), key)
		if err != nil {
			abortWithCode(c, apierror.ErrAuthInvalidAPIKey, "Invalid API key")
			return
		}

		if !apiKey.IsValid() {
			abortWithCode(c, apierror.ErrAuthExpiredAPIKey, "API key is expired or revoked")
			return
		}

		// Determine required resource from path
		if c.Request == nil || c.Request.URL == nil {
			abortWithCode(c, apierror.ErrGenInternal, "Invalid request")
			return
		}

		resource := getResourceFromPath(c.Request.URL.Path)
		if resource == "" {
			abortWithCode(c, apierror.ErrAuthUnknownResource, "Unknown resource type")
			return
		}

		// Check if API key has permission for this resource and method
		action := methodToAction[c.Request.Method]
		allowed := HasPermission(apiKey.Scopes, resource, c.Request.Method)

		if c.Request.Method == http.MethodPost && isReadQueryPath(c.Request.URL.Path) {
			action = ActionRead
			allowed = allowed || HasPermission(apiKey.Scopes, resource, http.MethodGet)
		}
		if !allowed {
			abortWithCode(c, apierror.ErrAuthInsufficientPermissions, "Insufficient permissions for "+string(resource)+":"+string(action))
			return
		}

		if c.Request.Method == http.MethodGet {
			missing := missingIncludeReadPermission(c.FullPath(), c.QueryArray("include"), apiKey.Scopes)
			if missing != "" {
				abortWithCode(c, apierror.ErrAuthInsufficientPermissions,
					"Insufficient permissions for "+BuildScope(missing, ActionRead))
				return
			}
		}

		if failure := authorizeSearchCollections(c, apiKey.Scopes); failure != nil {
			abortWithCode(c, failure.code, failure.message)
			return
		}

		// For entity-creation POST requests, inject the API key ID into metadata
		if shouldInjectAPIKeyMetadata(c, resource) {
			if err := injectAPIKeyToMetadata(c, apiKey.APIKeyID); err != nil {
				logrus.Error("Failed to inject API key ID into metadata:", err)
			}
		}

		// Update last used timestamp in background without touching the pooled
		// Gin context or the request context (which cancels once the response is written).
		apiKeyID := apiKey.APIKeyID
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = m.service.UpdateLastUsed(ctx, apiKeyID)
		}()

		c.Set("apiKey", apiKey)
		c.Next()
	}
}

// extractKey retrieves the authentication key from the X-Blnk-Key header.
//
// Parameters:
// - c: The Gin context containing the request headers.
//
// Returns:
// - string: The authentication key, or empty string if not found.
func extractKey(c *gin.Context) string {
	return c.GetHeader(KeyHeader)
}
