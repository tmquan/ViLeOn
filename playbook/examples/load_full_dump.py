"""Bulk-load the full N-Triples dump into an on-disk pyoxigraph store."""
import gzip

from pyoxigraph import RdfFormat, Store

store = Store("vileon-store")  # RocksDB directory, created if missing
with gzip.open("rdf/vileon-kg.nt.gz", "rb") as dump:
    store.bulk_load(dump, format=RdfFormat.N_TRIPLES)
store.optimize()
print(f"{len(store):,} triples in vileon-store/")
