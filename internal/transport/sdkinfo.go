package transport

import "runtime/debug"

const (
	// modulePath is the module the SDK is released as.
	modulePath = "go.edelbyte.io/sdk"
	// unknownVersion stands in when the build records no version for the SDK: a test run of the SDK's own module, a
	// local checkout, a build without module information.
	unknownVersion = "0+unknown"
)

// Version returns the release version of the SDK that is linked into the running program.
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return unknownVersion
	}

	return versionOf(info)
}

func versionOf(info *debug.BuildInfo) string {
	for _, dep := range info.Deps {
		if dep.Path != modulePath {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}

		return known(dep.Version)
	}
	if info.Main.Path == modulePath {
		return known(info.Main.Version)
	}

	return unknownVersion
}

func known(version string) string {
	if version == "" || version == "(devel)" {
		return unknownVersion
	}

	return version
}

// ClientVersion is the value of the x-ms-client-version header: the SDK's product name and its version.
func ClientVersion() string {
	return "Edelbyte.Go.Client:" + Version()
}

// UserAgent is the value of the User-Agent header of every query, management and ingest request.
func UserAgent() string {
	return "edelbyte-go/" + Version()
}
