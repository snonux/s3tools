package internal

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// ObjectLister provides the S3 listing calls used by discovery and inventory.
type ObjectLister interface {
	ListObjectVersions(context.Context, *s3.ListObjectVersionsInput, ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

// ObjectEntry identifies one deletion unit and its stored bytes.
type ObjectEntry struct {
	Key          string
	VersionID    string
	Size         int64
	DeleteMarker bool
}

// Inventory is the eligible content found beneath a selected prefix.
type Inventory struct {
	Entries []ObjectEntry
	Bytes   int64
}

// InventoryProgress reports completed listing pages and eligible objects.
type InventoryProgress struct {
	Pages   int
	Objects int
	Bytes   int64
}

// DiscoveryProgress reports completed pages and unique top-level prefixes.
type DiscoveryProgress struct {
	Pages    int
	Prefixes int
}

// DiscoverPrefixes lists every top-level directory prefix in bucket.
func DiscoverPrefixes(ctx context.Context, client ObjectLister, bucket string, versioning Versioning, exclusions []string) ([]string, error) {
	return DiscoverPrefixesWithProgress(ctx, client, bucket, versioning, exclusions, nil)
}

// DiscoverPrefixesWithProgress lists prefixes and reports each completed page.
func DiscoverPrefixesWithProgress(ctx context.Context, client ObjectLister, bucket string, versioning Versioning, exclusions []string, onPage func(DiscoveryProgress)) ([]string, error) {
	if versioning == Versioned {
		return discoverVersionedPrefixes(ctx, client, bucket, exclusions, onPage)
	}

	return discoverUnversionedPrefixes(ctx, client, bucket, exclusions, onPage)
}

// InventoryPrefix lists deletion units under prefix, excluding protected keys.
func InventoryPrefix(ctx context.Context, client ObjectLister, bucket, prefix string, versioning Versioning, exclusions []string) (Inventory, error) {
	return InventoryPrefixWithProgress(ctx, client, bucket, prefix, versioning, exclusions, nil)
}

// InventoryPrefixWithProgress inventories a prefix and reports each completed page.
func InventoryPrefixWithProgress(ctx context.Context, client ObjectLister, bucket, prefix string, versioning Versioning, exclusions []string, onPage func(InventoryProgress)) (Inventory, error) {
	inventory := Inventory{}
	pages := 0
	err := walkPrefixInventory(ctx, client, bucket, prefix, versioning, exclusions, func(page Inventory) error {
		inventory.Entries = append(inventory.Entries, page.Entries...)
		inventory.Bytes += page.Bytes
		pages++
		if onPage != nil {
			onPage(InventoryProgress{Pages: pages, Objects: len(inventory.Entries), Bytes: inventory.Bytes})
		}
		return nil
	})
	if err != nil {
		return Inventory{}, err
	}
	return inventory, nil
}

// walkPrefixInventory visits one listing page at a time. Of prior pages it
// retains only the cursors, so it can reject a listing that repeats itself.
func walkPrefixInventory(ctx context.Context, client ObjectLister, bucket, prefix string, versioning Versioning, exclusions []string, visit func(Inventory) error) error {
	if err := validatePrefix(prefix); err != nil {
		return err
	}
	if IsExcluded(prefix, exclusions) {
		return fmt.Errorf("prefix %q is protected by an exclusion", prefix)
	}
	if versioning == Versioned {
		return walkVersions(ctx, client, bucket, prefix, exclusions, visit)
	}
	return walkObjects(ctx, client, bucket, prefix, exclusions, visit)
}

// IsExcluded reports whether key matches an exact-key or subtree protection rule.
func IsExcluded(key string, exclusions []string) bool {
	for _, exclusion := range exclusions {
		if strings.HasSuffix(exclusion, "/") && strings.HasPrefix(key, exclusion) {
			return true
		}
		if key == exclusion {
			return true
		}
	}

	return false
}

func discoverVersionedPrefixes(ctx context.Context, client ObjectLister, bucket string, exclusions []string, onPage func(DiscoveryProgress)) ([]string, error) {
	prefixes := make(map[string]struct{})
	cursors := cursorHistory{}
	pages := 0
	var keyMarker, versionMarker *string
	for {
		result, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Delimiter: aws.String("/"), EncodingType: types.EncodingTypeUrl, KeyMarker: keyMarker, VersionIdMarker: versionMarker})
		if err != nil {
			return nil, fmt.Errorf("list versioned prefixes in %q: %w", bucket, err)
		}
		if result == nil {
			return nil, fmt.Errorf("list versioned prefixes in %q: empty response", bucket)
		}
		if err := decodeListObjectVersions(result); err != nil {
			return nil, fmt.Errorf("list versioned prefixes in %q: decode URL-encoded keys: %w", bucket, err)
		}
		for _, item := range result.CommonPrefixes {
			prefix := aws.ToString(item.Prefix)
			if prefix != "" && !IsExcluded(prefix, exclusions) {
				prefixes[prefix] = struct{}{}
			}
		}
		for _, item := range result.Versions {
			addDirectoryMarker(prefixes, aws.ToString(item.Key), exclusions)
		}
		for _, item := range result.DeleteMarkers {
			addDirectoryMarker(prefixes, aws.ToString(item.Key), exclusions)
		}
		pages++
		if onPage != nil {
			onPage(DiscoveryProgress{Pages: pages, Prefixes: len(prefixes)})
		}
		if !aws.ToBool(result.IsTruncated) {
			return sortedPrefixes(prefixes), nil
		}
		if result.NextKeyMarker == nil || result.NextVersionIdMarker == nil {
			return nil, fmt.Errorf("list versioned prefixes in %q: truncated response has no markers", bucket)
		}
		keyMarker, versionMarker = result.NextKeyMarker, result.NextVersionIdMarker
		if !cursors.advance(listingCursor{marker: *keyMarker, versionID: *versionMarker}) {
			return nil, fmt.Errorf("list versioned prefixes in %q: truncated response has non-advancing markers %q, %q", bucket, *keyMarker, *versionMarker)
		}
	}
}

func discoverUnversionedPrefixes(ctx context.Context, client ObjectLister, bucket string, exclusions []string, onPage func(DiscoveryProgress)) ([]string, error) {
	prefixes := make(map[string]struct{})
	cursors := cursorHistory{}
	pages := 0
	var continuationToken *string
	for {
		result, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Delimiter: aws.String("/"), EncodingType: types.EncodingTypeUrl, ContinuationToken: continuationToken})
		if err != nil {
			return nil, fmt.Errorf("list prefixes in %q: %w", bucket, err)
		}
		if result == nil {
			return nil, fmt.Errorf("list prefixes in %q: empty response", bucket)
		}
		if err := decodeListObjectsV2(result); err != nil {
			return nil, fmt.Errorf("list prefixes in %q: decode URL-encoded keys: %w", bucket, err)
		}
		for _, item := range result.CommonPrefixes {
			prefix := aws.ToString(item.Prefix)
			if prefix != "" && !IsExcluded(prefix, exclusions) {
				prefixes[prefix] = struct{}{}
			}
		}
		for _, item := range result.Contents {
			addDirectoryMarker(prefixes, aws.ToString(item.Key), exclusions)
		}
		pages++
		if onPage != nil {
			onPage(DiscoveryProgress{Pages: pages, Prefixes: len(prefixes)})
		}
		if !aws.ToBool(result.IsTruncated) {
			return sortedPrefixes(prefixes), nil
		}
		if result.NextContinuationToken == nil {
			return nil, fmt.Errorf("list prefixes in %q: truncated response has no continuation token", bucket)
		}
		continuationToken = result.NextContinuationToken
		if !cursors.advance(listingCursor{marker: *continuationToken}) {
			return nil, fmt.Errorf("list prefixes in %q: truncated response has non-advancing continuation token %q", bucket, *continuationToken)
		}
	}
}

func walkVersions(ctx context.Context, client ObjectLister, bucket, prefix string, exclusions []string, visit func(Inventory) error) error {
	cursors := cursorHistory{}
	var keyMarker, versionMarker *string
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		inventory := Inventory{}
		result, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix), EncodingType: types.EncodingTypeUrl, KeyMarker: keyMarker, VersionIdMarker: versionMarker})
		if err != nil {
			return fmt.Errorf("list versions below %q: %w", prefix, err)
		}
		if result == nil {
			return fmt.Errorf("list versions below %q: empty response", prefix)
		}
		if err := decodeListObjectVersions(result); err != nil {
			return fmt.Errorf("list versions below %q: decode URL-encoded keys: %w", prefix, err)
		}
		for _, object := range result.Versions {
			key := aws.ToString(object.Key)
			if !IsExcluded(key, exclusions) {
				addEntry(&inventory, ObjectEntry{Key: key, VersionID: aws.ToString(object.VersionId), Size: aws.ToInt64(object.Size)})
			}
		}
		for _, marker := range result.DeleteMarkers {
			key := aws.ToString(marker.Key)
			if !IsExcluded(key, exclusions) {
				addEntry(&inventory, ObjectEntry{Key: key, VersionID: aws.ToString(marker.VersionId), DeleteMarker: true})
			}
		}
		if err := visit(inventory); err != nil {
			return err
		}
		if !aws.ToBool(result.IsTruncated) {
			return nil
		}
		if result.NextKeyMarker == nil || result.NextVersionIdMarker == nil {
			return fmt.Errorf("list versions below %q: truncated response has no markers", prefix)
		}
		keyMarker, versionMarker = result.NextKeyMarker, result.NextVersionIdMarker
		if !cursors.advance(listingCursor{marker: *keyMarker, versionID: *versionMarker}) {
			return fmt.Errorf("list versions below %q: truncated response has non-advancing markers %q, %q", prefix, *keyMarker, *versionMarker)
		}
	}
}

func walkObjects(ctx context.Context, client ObjectLister, bucket, prefix string, exclusions []string, visit func(Inventory) error) error {
	cursors := cursorHistory{}
	var continuationToken *string
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		inventory := Inventory{}
		result, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix), EncodingType: types.EncodingTypeUrl, ContinuationToken: continuationToken})
		if err != nil {
			return fmt.Errorf("list objects below %q: %w", prefix, err)
		}
		if result == nil {
			return fmt.Errorf("list objects below %q: empty response", prefix)
		}
		if err := decodeListObjectsV2(result); err != nil {
			return fmt.Errorf("list objects below %q: decode URL-encoded keys: %w", prefix, err)
		}
		for _, object := range result.Contents {
			key := aws.ToString(object.Key)
			if !IsExcluded(key, exclusions) {
				addEntry(&inventory, ObjectEntry{Key: key, Size: aws.ToInt64(object.Size)})
			}
		}
		if err := visit(inventory); err != nil {
			return err
		}
		if !aws.ToBool(result.IsTruncated) {
			return nil
		}
		if result.NextContinuationToken == nil {
			return fmt.Errorf("list objects below %q: truncated response has no continuation token", prefix)
		}
		continuationToken = result.NextContinuationToken
		if !cursors.advance(listingCursor{marker: *continuationToken}) {
			return fmt.Errorf("list objects below %q: truncated response has non-advancing continuation token %q", prefix, *continuationToken)
		}
	}
}

// listingCursor is where a truncated listing resumes: the ListObjectsV2
// continuation token, or the ListObjectVersions key and version ID marker pair.
type listingCursor struct {
	marker    string
	versionID string
}

// cursorHistory holds every cursor that one listing has resumed from.
type cursorHistory map[listingCursor]struct{}

// advance records next and reports whether it moves the listing forward. A
// cursor used before leads back to pages that are already counted, and a service
// that keeps returning it would never end the listing. Checking all earlier
// cursors, not only the latest, also catches a service that alternates between
// several; it costs one small entry per page of up to 1,000 keys. An empty cursor
// would restart the listing from the beginning.
func (history cursorHistory) advance(next listingCursor) bool {
	if _, used := history[next]; used || next == (listingCursor{}) {
		return false
	}
	history[next] = struct{}{}
	return true
}

func addEntry(inventory *Inventory, entry ObjectEntry) {
	inventory.Entries = append(inventory.Entries, entry)
	inventory.Bytes += entry.Size
}

func sortedPrefixes(prefixes map[string]struct{}) []string {
	result := make([]string, 0, len(prefixes))
	for prefix := range prefixes {
		result = append(result, prefix)
	}
	sort.Strings(result)
	return result
}

func addDirectoryMarker(prefixes map[string]struct{}, key string, exclusions []string) {
	if strings.HasSuffix(key, "/") && !IsExcluded(key, exclusions) {
		prefixes[key] = struct{}{}
	}
}

func validatePrefix(prefix string) error {
	if prefix == "" || prefix == "/" || !strings.HasSuffix(prefix, "/") {
		return fmt.Errorf("prefix %q must be a non-root directory ending in /", prefix)
	}
	return nil
}
