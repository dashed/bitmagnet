# Optional local image. Keep the two builders and their inputs in their own Dockerfiles.
variable "REVISION" { default = "" }
variable "SOURCE_TREE" { default = "" }
variable "REACT_TREE" { default = "" }

target "api-runtime" {
  context    = "bitmagnet-rs"
  dockerfile = "docker/Dockerfile.api"
  args       = { REVISION = REVISION, SOURCE_TREE = SOURCE_TREE }
}

target "react-build" {
  context    = "."
  dockerfile = "ci.Dockerfile"
  target     = "webui-react-builder"
}

target "api-react" {
  tags = ["bitmagnet-api:react-local"]
  contexts = {
    server = "target:api-runtime"
    web    = "target:react-build"
  }
  args = { REACT_TREE = REACT_TREE }
  dockerfile-inline = <<DOCKERFILE
FROM server
ARG REACT_TREE
RUN --network=none test "$${#REACT_TREE}" -eq 40 && case "$REACT_TREE" in *[!0-9a-f]*) exit 1 ;; esac
LABEL io.bitmagnet.react-source-tree="$REACT_TREE"
COPY --from=web --chown=0:0 /src/webui-react/dist/ /usr/share/bitmagnet/react/
DOCKERFILE
}
