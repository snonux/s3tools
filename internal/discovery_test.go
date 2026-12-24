package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeObjectLister struct {
	versionPages []*s3.ListObjectVersionsOutput
	objectPages  []*s3.ListObjectsV2Output
	versionErr   error
	objectErr    error
	versionCalls []*s3.ListObjectVersionsInput
	objectCalls  []*s3.ListObjectsV2Input
}

func (client *fakeObjectLister) ListObjectVersions(_ context.Context, input *s3.ListObjectVersionsInput, _ ...func(*s3.Options)) (*s3.ListObjectVersionsOutput, error) {
	client.versionCalls = append(client.versionCalls, input)
	if client.versionErr != nil {
		return nil, client.versionErr
	}
	page := client.versionPages[0]
	client.versionPages = client.versionPages[1:]
	return page, nil
}

func (client *fakeObjectLister) ListObjectsV2(_ context.Context, input *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	client.objectCalls = append(client.objectCalls, input)
	if client.objectErr != nil {
		return nil, client.objectErr
	}
	page := client.objectPages[0]
	client.objectPages = client.objectPages[1:]
	return page, nil
}

var _ ObjectLister = (*fakeObjectLister)(nil)

func TestDiscoverPrefixes(t *testing.T) {
	versioned := &fakeObjectLister{versionPages: []*s3.ListObjectVersionsOutput{
		{IsTruncated: aws.Bool(true), NextKeyMarker: aws.String("b/"), NextVersionIdMarker: aws.String("v1"), CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("b/")}, {Prefix: aws.String("a/")}}},
		{CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("b/")}, {Prefix: aws.String("old/")}}, Versions: []types.ObjectVersion{{Key: aws.String("version-marker/")}}, DeleteMarkers: []types.DeleteMarkerEntry{{Key: aws.String("stale/")}}},
	}}
	got, err := DiscoverPrefixes(context.Background(), versioned, "bucket", Versioned, []string{"b/"})
	if err != nil || !reflect.DeepEqual(got, []string{"a/", "old/", "stale/", "version-marker/"}) {
		t.Fatalf("versioned = %#v, %v", got, err)
	}
	if aws.ToString(versioned.versionCalls[1].KeyMarker) != "b/" || aws.ToString(versioned.versionCalls[1].VersionIdMarker) != "v1" {
		t.Fatal("version pagination markers not forwarded")
	}

	unversioned := &fakeObjectLister{objectPages: []*s3.ListObjectsV2Output{{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next"), CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("live/")}}}, {CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("later/")}}, Contents: []types.Object{{Key: aws.String("empty/")}}}}}
	got, err = DiscoverPrefixes(context.Background(), unversioned, "bucket", Unversioned, nil)
	if err != nil || !reflect.DeepEqual(got, []string{"empty/", "later/", "live/"}) {
		t.Fatalf("unversioned = %#v, %v", got, err)
	}
	if aws.ToString(unversioned.objectCalls[1].ContinuationToken) != "next" {
		t.Fatal("object continuation token not forwarded")
	}
}

func TestDiscoverPrefixesReportsCompletedPages(t *testing.T) {
	tests := []struct {
		name       string
		versioning Versioning
		client     *fakeObjectLister
	}{
		{
			name:       "unversioned",
			versioning: Unversioned,
			client: &fakeObjectLister{objectPages: []*s3.ListObjectsV2Output{
				{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next"), CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("a/")}, {Prefix: aws.String("keep/")}}},
				{CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("b/")}, {Prefix: aws.String("a/")}}},
			}},
		},
		{
			name:       "versioned",
			versioning: Versioned,
			client: &fakeObjectLister{versionPages: []*s3.ListObjectVersionsOutput{
				{IsTruncated: aws.Bool(true), NextKeyMarker: aws.String("a/"), NextVersionIdMarker: aws.String("v1"), CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("a/")}, {Prefix: aws.String("keep/")}}},
				{CommonPrefixes: []types.CommonPrefix{{Prefix: aws.String("b/")}, {Prefix: aws.String("a/")}}},
			}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var updates []DiscoveryProgress
			prefixes, err := DiscoverPrefixesWithProgress(context.Background(), test.client, "bucket", test.versioning, []string{"keep/"}, func(progress DiscoveryProgress) {
				updates = append(updates, progress)
			})
			if err != nil || !reflect.DeepEqual(prefixes, []string{"a/", "b/"}) || !reflect.DeepEqual(updates, []DiscoveryProgress{{Pages: 1, Prefixes: 1}, {Pages: 2, Prefixes: 2}}) {
				t.Fatalf("prefixes = %#v, updates = %#v, error = %v", prefixes, updates, err)
			}
		})
	}

	client := &fakeObjectLister{objectErr: errors.New("denied")}
	var updates []DiscoveryProgress
	if _, err := DiscoverPrefixesWithProgress(context.Background(), client, "bucket", Unversioned, nil, func(progress DiscoveryProgress) {
		updates = append(updates, progress)
	}); err == nil || len(updates) != 0 {
		t.Fatalf("error = %v, updates = %#v", err, updates)
	}
}

func TestInventoryPrefix(t *testing.T) {
	client := &fakeObjectLister{versionPages: []*s3.ListObjectVersionsOutput{
		{IsTruncated: aws.Bool(true), NextKeyMarker: aws.String("p/a"), NextVersionIdMarker: aws.String("v1"), Versions: []types.ObjectVersion{{Key: aws.String("p/a"), VersionId: aws.String("1"), Size: aws.Int64(3)}, {Key: aws.String("p/keep/a"), VersionId: aws.String("2"), Size: aws.Int64(9)}}, DeleteMarkers: []types.DeleteMarkerEntry{{Key: aws.String("p/dead"), VersionId: aws.String("3")}}},
		{Versions: []types.ObjectVersion{{Key: aws.String("p/root.txt"), VersionId: aws.String("4"), Size: aws.Int64(8)}}},
	}}
	inventory, err := InventoryPrefix(context.Background(), client, "bucket", "p/", Versioned, []string{"p/keep/", "p/root.txt"})
	if err != nil {
		t.Fatal(err)
	}
	if inventory.Bytes != 3 || len(inventory.Entries) != 2 || !inventory.Entries[1].DeleteMarker {
		t.Fatalf("inventory = %#v", inventory)
	}
}

func TestInventoryPrefixReportsCompletedPagesAndStopsOnError(t *testing.T) {
	client := &fakeObjectLister{objectPages: []*s3.ListObjectsV2Output{
		{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next"), Contents: []types.Object{{Key: aws.String("p/a"), Size: aws.Int64(3)}, {Key: aws.String("p/keep/b"), Size: aws.Int64(9)}}},
		{Contents: []types.Object{{Key: aws.String("p/c"), Size: aws.Int64(5)}}},
	}}
	var updates []InventoryProgress
	inventory, err := InventoryPrefixWithProgress(context.Background(), client, "bucket", "p/", Unversioned, []string{"p/keep/"}, func(progress InventoryProgress) {
		updates = append(updates, progress)
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(updates, []InventoryProgress{{Pages: 1, Objects: 1, Bytes: 3}, {Pages: 2, Objects: 2, Bytes: 8}}) || len(inventory.Entries) != 2 {
		t.Fatalf("updates = %#v, inventory = %#v", updates, inventory)
	}

	updates = nil
	client = &fakeObjectLister{objectErr: errors.New("denied")}
	if _, err := InventoryPrefixWithProgress(context.Background(), client, "bucket", "p/", Unversioned, nil, func(progress InventoryProgress) {
		updates = append(updates, progress)
	}); err == nil || len(updates) != 0 {
		t.Fatalf("error = %v, updates = %#v", err, updates)
	}
}

// cursorPage describes one truncated fake page: its ListObjectsV2 token, and the
// ListObjectVersions markers, which also name the page's only object.
type cursorPage struct{ token, key, version string }

// cursorLister serves one 5-byte object per page. The final empty page lets a
// listing that follows a repeated cursor finish with double-counted objects
// instead of hanging the test.
func cursorLister(pages []cursorPage) *fakeObjectLister {
	client := &fakeObjectLister{}
	for _, page := range pages {
		client.objectPages = append(client.objectPages, &s3.ListObjectsV2Output{
			IsTruncated: aws.Bool(true), NextContinuationToken: aws.String(page.token),
			Contents: []types.Object{{Key: aws.String(page.key), Size: aws.Int64(5)}},
		})
		client.versionPages = append(client.versionPages, &s3.ListObjectVersionsOutput{
			IsTruncated: aws.Bool(true), NextKeyMarker: aws.String(page.key), NextVersionIdMarker: aws.String(page.version),
			Versions: []types.ObjectVersion{{Key: aws.String(page.key), VersionId: aws.String(page.version), Size: aws.Int64(5)}},
		})
	}
	client.objectPages = append(client.objectPages, &s3.ListObjectsV2Output{})
	client.versionPages = append(client.versionPages, &s3.ListObjectVersionsOutput{})
	return client
}

func TestListingsRejectNonAdvancingCursors(t *testing.T) {
	ctx := context.Background()
	listings := map[string]func(ObjectLister, Versioning) (any, error){
		"discovery": func(client ObjectLister, versioning Versioning) (any, error) {
			return DiscoverPrefixes(ctx, client, "bucket", versioning, nil)
		},
		"inventory": func(client ObjectLister, versioning Versioning) (any, error) {
			return InventoryPrefix(ctx, client, "bucket", "p/", versioning, nil)
		},
		"dry-run": func(client ObjectLister, versioning Versioning) (any, error) {
			var report strings.Builder
			err := dryRunSelectedPrefixes(ctx, client, "bucket", []string{"p/"}, versioning, nil, &report, NewProgressRenderer(io.Discard, false))
			return report.String(), err
		},
	}
	sequences := map[string][]cursorPage{
		"repeated": {{"first", "p/a", "v1"}, {"first", "p/a", "v1"}},
		"cycling":  {{"first", "p/a", "v1"}, {"second", "p/b", "v1"}, {"first", "p/a", "v1"}},
		"empty":    {{}},
	}
	for operation, list := range listings {
		for sequence, pages := range sequences {
			for _, versioning := range []Versioning{Unversioned, Versioned} {
				t.Run(fmt.Sprintf("%s/%s/versioned=%t", operation, sequence, versioning == Versioned), func(t *testing.T) {
					client := cursorLister(pages)
					got, err := list(client, versioning)
					calls := len(client.objectCalls) + len(client.versionCalls)
					if err == nil || !strings.Contains(err.Error(), "non-advancing") || calls != len(pages) {
						t.Fatalf("result = %+v after %d calls, error = %v; want non-advancing cursor rejected after %d calls", got, calls, err, len(pages))
					}
				})
			}
		}
	}
}

func TestListingsFollowAdvancingCursors(t *testing.T) {
	// Either marker may stay the same between pages as long as the pair is new.
	pages := []cursorPage{{"first", "p/a", "v2"}, {"second", "p/a", "v1"}, {"third", "p/b", "v1"}}
	for _, versioning := range []Versioning{Unversioned, Versioned} {
		if _, err := DiscoverPrefixes(context.Background(), cursorLister(pages), "bucket", versioning, nil); err != nil {
			t.Errorf("versioned = %t: discovery error = %v", versioning == Versioned, err)
		}
		inventory, err := InventoryPrefix(context.Background(), cursorLister(pages), "bucket", "p/", versioning, nil)
		if err != nil || len(inventory.Entries) != 3 || inventory.Bytes != 15 {
			t.Errorf("versioned = %t: inventory = %+v, error = %v", versioning == Versioned, inventory, err)
		}
	}
}

func TestDiscoveryErrorsAndExclusions(t *testing.T) {
	client := &fakeObjectLister{objectErr: errors.New("denied")}
	if _, err := DiscoverPrefixes(context.Background(), client, "bucket", Unversioned, nil); err == nil {
		t.Fatal("expected list error")
	}
	if _, err := InventoryPrefix(context.Background(), client, "bucket", "", Unversioned, nil); err == nil {
		t.Fatal("expected root prefix rejection")
	}
	if _, err := InventoryPrefix(context.Background(), client, "bucket", "/", Unversioned, nil); err == nil {
		t.Fatal("expected slash root rejection")
	}
	if _, err := InventoryPrefix(context.Background(), client, "bucket", "keep/", Unversioned, []string{"keep/"}); err == nil {
		t.Fatal("expected protected prefix rejection")
	}
	if !IsExcluded("keep/a", []string{"keep/"}) || !IsExcluded("file", []string{"file"}) || IsExcluded("file2", []string{"file"}) {
		t.Fatal("exclusion matching failed")
	}
}
