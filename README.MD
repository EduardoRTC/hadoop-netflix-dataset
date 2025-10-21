docker compose up -d hadoop
docker compose run --rm jarbuilder
docker exec -e HADOOP_USER_NAME=root hadoop hadoop jar /data/netflix-analysis.jar /input /output