package api

import (
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"

	"github.com/blnkfinance/blnk/internal/apierror"
	"github.com/blnkfinance/blnk/model"
	"github.com/gin-gonic/gin"
)

func (a Api) ListUnmatchedExternal(c *gin.Context) {
	id := c.Param("id")
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "50"))
	if err != nil || limit < 1 || limit > 100 {
		respondCode(c, apierror.ErrGenValidation, "limit must be an integer from 1 to 100", nil)
		return
	}
	var after int64
	if cursor := c.Query("cursor"); cursor != "" {
		decoded, decodeErr := base64.RawURLEncoding.DecodeString(cursor)
		run, row, valid := strings.Cut(string(decoded), ":")
		after, err = strconv.ParseInt(row, 10, 64)
		if decodeErr != nil || !valid || run != id || err != nil || after <= 0 {
			respondCode(c, apierror.ErrGenValidation, "Invalid reconciliation cursor", nil)
			return
		}
	}

	items, err := a.blnk.ListUnmatchedExternal(c.Request.Context(), id, after, limit+1)
	if err != nil {
		respondError(c, err)
		return
	}
	var next *string
	if len(items) > limit {
		cursor := base64.RawURLEncoding.EncodeToString([]byte(id + ":" + strconv.FormatInt(items[limit-1].RowID, 10)))
		next = &cursor
		items = items[:limit]
	}
	c.JSON(http.StatusOK, struct {
		Items      []model.UnmatchedExternalTransaction `json:"items"`
		NextCursor *string                              `json:"next_cursor"`
	}{items, next})
}
