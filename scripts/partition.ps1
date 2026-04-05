param(
  [string]$Container = "minidynamo-node5",
  [switch]$Heal
)

$network = (docker inspect minidynamo-node1 --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}')
if ($Heal) {
  docker network connect $network $Container
  exit $LASTEXITCODE
}

docker network disconnect $network $Container
