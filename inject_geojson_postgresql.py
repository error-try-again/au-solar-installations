import geopandas as gpd
from sqlalchemy import create_engine

def inject_geojson_to_postgis(
    geojson_path,
    table_name,
    db_url="postgresql+psycopg2://postgres:password@localhost:5432/gisdb",
    schema="public",
    if_exists="replace"  # options: 'fail', 'replace', 'append'
):
    """
    Loads a GeoJSON file into a PostGIS table using SQLAlchemy and GeoPandas.
    Adds a spatial GiST index on the geometry column for fast spatial queries.
    """
    print(f"🗺️ Reading GeoJSON: {geojson_path}")
    gdf = gpd.read_file(geojson_path)

    # Ensure CRS is WGS84 (EPSG:4326)
    if gdf.crs is None or str(gdf.crs).lower() not in ("epsg:4326", "wgs 84"):
        gdf = gdf.set_crs("EPSG:4326", allow_override=True)
    print(f"🔌 Connecting to database: {db_url}")
    engine = create_engine(db_url)

    # Upload to PostGIS
    print(f"⬆️ Inserting into table '{table_name}' ({if_exists}) in schema '{schema}'")
    gdf.to_postgis(
        name=table_name,
        con=engine,
        schema=schema,
        if_exists=if_exists,
        index=False
    )
    print(f"✅ GeoJSON injected to PostGIS as {schema}.{table_name} ({len(gdf)} rows)")

    # --- Add spatial index on geometry column ---
    with engine.connect() as conn:
        insp = inspect(conn)
        # Detect geometry column (commonly 'geometry' or 'geom')
        columns = insp.get_columns(table_name, schema=schema)
        geom_col = next((c['name'] for c in columns if c['type'].__class__.__name__.lower().startswith('geometry')), None)
        if geom_col is None:
            # fallback: find column called 'geometry' or 'geom'
            for c in columns:
                if c['name'].lower() in ("geometry", "geom"):
                    geom_col = c['name']
                    break
        if not geom_col:
            raise RuntimeError(f"Could not auto-detect geometry column in {schema}.{table_name}.")

        index_name = f"idx_{table_name}_geom"
        print(f"🏗️  Creating GiST spatial index on '{schema}.{table_name}({geom_col})' ...")
        conn.execute(
            text(f'CREATE INDEX IF NOT EXISTS "{index_name}" ON "{schema}"."{table_name}" USING GIST ("{geom_col}");')
        )
        print(f"📈 Analyzing table for query planner ...")
        conn.execute(
            text(f'ANALYZE "{schema}"."{table_name}";')
        )
        print(f"✅ Spatial index '{index_name}' created and table analyzed.")

# Example usage:
inject_geojson_to_postgis(
    geojson_path="normalized/merged_kepler_ready.geojson",
    table_name="solar_installations_sa1",
    db_url="postgresql+psycopg2://postgres:password@localhost:5432/gisdb"
)