variable "INCLUDE_LOCAL_MODELS" {
  default = "false"
}

variable "PRELOAD_ML_MODELS" {
  default = "false"
}

variable "NEXT_PUBLIC_BASE_PATH" {
  default = ""
}

variable "STANDALONE_TAG" {
  default = "omh-standalone:ci"
}

variable "CP_TAG" {
  default = "omh-cp:ci"
}

variable "CACHE_TO" {
  default = ""
}

group "ci" {
  targets = ["standalone", "cp-only"]
}

target "standalone" {
  context    = "."
  dockerfile = "docker/Dockerfile"
  target     = "standalone"
  args = {
    INCLUDE_LOCAL_MODELS  = INCLUDE_LOCAL_MODELS
    PRELOAD_ML_MODELS     = PRELOAD_ML_MODELS
    NEXT_PUBLIC_BASE_PATH = NEXT_PUBLIC_BASE_PATH
  }
  tags       = [STANDALONE_TAG]
  output     = ["type=docker"]
  cache-from = ["type=gha,scope=omh-ci-slim", "type=gha,scope=omh-standalone-slim"]
  cache-to   = CACHE_TO != "" ? [CACHE_TO] : []
}

target "cp-only" {
  context    = "."
  dockerfile = "docker/Dockerfile"
  target     = "cp-only"
  args = {
    NEXT_PUBLIC_BASE_PATH = NEXT_PUBLIC_BASE_PATH
  }
  tags       = [CP_TAG]
  output     = ["type=docker"]
  cache-from = ["type=gha,scope=omh-ci-slim", "type=gha,scope=omh-cp-only", "type=gha,scope=omh-standalone-slim"]
}
