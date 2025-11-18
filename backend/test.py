from elasticsearch import Elasticsearch

es = Elasticsearch("http://localhost:9200")

info = es.info()

# es.get(index="my_index", id="my_id")
# print(info["version"]["number"])


es.delete_by_query(
            index='image-embeddings',
            body={"query": {"match_all": {}}}
        )

