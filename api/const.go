package api

var API_MAJOR_VERSION = 1
var MIN_API_MINOR_VERSION = 44
var CURRENT_API_MINOR_VERSION = 57

const API_VERSION = "1.57"
const BUILD_VERSION = "1"
const CACHE_CONTROL = "no-cache, no-store, must-revalidate"
const DOCKER_EXPERIMENTAL = "false"
const PRAGMA = "no-cache"
const SWARM = "inactive"

const (
	ERROR_404 = "No such object"
	ERROR_405 = "Method not allowed"
	ERROR_500 = "Internal server error"
	ERROR_501 = "Not implemented"

	ERROR_RENAME_UNSUPPORTED = "wslc can't rename containers; remove the container and create it again with the new name"
)
