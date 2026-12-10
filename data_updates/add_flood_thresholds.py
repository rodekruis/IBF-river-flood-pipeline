import requests
import os
import urllib.request
from datetime import datetime
import pandas as pd
from bs4 import BeautifulSoup
import rasterio
from rasterstats import zonal_stats
from floodpipeline.load import Load
from floodpipeline.settings import Settings
from floodpipeline.secrets import Secrets
from floodpipeline.data import (
    Threshold,
    ThresholdDataUnit,
    ThresholdStationDataUnit,
    StationDataSet,
    AdminDataSet,
)
from shapely import Point
from shapely.geometry import box
import geopandas as gpd
import click

RETURN_PERIODS = [
    1.5,
    2.0,
    5.0,
    10.0,
    20.0,
    50.0,
    100.0,
    200.0,
    500.0,
]
# Thresholds of areas without a value in the threshold maps; never reached
NO_THRESHOLD = 1.0e6
secrets = Secrets()
settings = Settings("config/config.yaml")
load = Load(settings=settings, secrets=secrets)


@click.command()
@click.option("--country", "-c", help="country ISO3", default="all")
@click.option(
    "--threshold-ratios",
    "-r",
    help="CSV with station_code, return_period, ratio: scale the thresholds of the threshold maps with these "
    "(e.g. config/glofas_v5_threshold_ratios.csv for v5 until ECMWF publishes its v5 maps)",
    default=None,
)
def add_flood_thresholds(country, threshold_ratios):
    os.makedirs("data/updates", exist_ok=True)
    ratios = load_threshold_ratios(threshold_ratios) if threshold_ratios else None

    if country != "all" and country not in [
        c["name"] for c in settings.get_setting("countries")
    ]:
        raise ValueError(f"No config found for country {country}")

    # Download flood thresholds
    html_page = BeautifulSoup(
        requests.get(settings.get_setting("glofas_threshold_url")).text,
        features="lxml",
    )
    flood_thresholds_files = {}
    for rp in RETURN_PERIODS:
        filename = (
            f"{settings.get_setting('glofas_threshold_files')}_{'{:.1f}'.format(rp)}.nc"
        )
        filepath = os.path.join("data", "updates", filename)
        if not os.path.exists(filepath):
            print(f"Downloading {filename}")
            urls = html_page.find_all("a", href=True)
            url = f'https://confluence.ecmwf.int{next(url["href"] for url in urls if filename in url["href"])}'
            urllib.request.urlretrieve(url, filepath)
        flood_thresholds_files[rp] = filepath

    # loop over countries
    for country_settings in settings.get_setting("countries"):
        if country != "all" and country != country_settings["name"]:
            continue
        country_name = country_settings["name"]
        ttdus = []

        # calculate thresholds per admin division
        for adm_level in country_settings["admin-levels"]:
            print(f"Calculating thresholds for {country_name}, admin level {adm_level}")
            country_gdf = load.get_adm_boundaries(
                country=country_name, adm_level=int(adm_level)
            )
            for rp, filename in flood_thresholds_files.items():
                with rasterio.open(filename) as src:
                    raster_array = src.read(1)
                    transform = src.transform
                # Perform zonal statistics
                stats = zonal_stats(
                    country_gdf,
                    raster_array,
                    affine=transform,
                    stats=["max", "median"],
                    all_touched=True,
                    nodata=0.0,
                )
                df = pd.DataFrame(stats).rename(
                    columns={"max": f"max_{rp}", "median": f"median_{rp}"}
                )
                country_gdf = pd.concat([country_gdf, df], axis=1)
            for ix, row in country_gdf.iterrows():
                ttdu = ThresholdDataUnit(
                    adm_level=int(adm_level),
                    pcode=row[f"adm{adm_level}_pcode"],
                    thresholds=[
                        Threshold(
                            return_period=float(rp),
                            threshold_value=(
                                row[f"max_{rp}"]
                                if not pd.isna(row[f"max_{rp}"])
                                else NO_THRESHOLD
                            ),
                        )
                        for rp in RETURN_PERIODS
                    ],
                )
                ttdus.append(ttdu)

        # admin division thresholds are saved after the station-pcode mapping, which scaling by ratios needs
        threshold_data = AdminDataSet(
            country=country_name,
            timestamp=datetime.today(),
            adm_levels=country_settings["admin-levels"],
            data_units=ttdus,
        )

        print(f"Calculating station thresholds for {country_name}")
        # extract thresholds for GloFAS stations based on their coordinates
        stations = load.get_stations(country=country_name)
        threshold_stations = {}
        for rp, filename in flood_thresholds_files.items():
            with rasterio.open(filename) as src:
                for station in stations:
                    coords = [(float(station["lon"]), float(station["lat"]))]
                    discharge = float([x[0] for x in src.sample(coords, indexes=1)][0])
                    if station["stationCode"] not in threshold_stations.keys():
                        threshold_stations[station["stationCode"]] = []
                    threshold_stations[station["stationCode"]].append(
                        Threshold(return_period=float(rp), threshold_value=discharge)
                    )

        print(
            f"Determining pcodes associated to each station for country {country_name}"
        )
        pcodes_stations = {}

        # if there is an explicit mapping, use that
        district_mapping = f"config/{country_name}_station_district_mapping.csv"
        if os.path.exists(district_mapping):
            df = pd.read_csv(district_mapping, dtype={"placeCode": str})
            bottom_adm_level = country_settings["admin-levels"][-1]
            for station_code in df["glofasStation"].unique():
                if station_code == "no_station":
                    continue
                pcodes_stations[station_code] = {
                    bottom_adm_level: list(
                        df[df["glofasStation"] == station_code]["placeCode"].unique()
                    )
                }
                for adm_level in reversed(country_settings["admin-levels"][:-1]):
                    adm_gdf = load.get_adm_boundaries(
                        country=country_name, adm_level=adm_level + 1
                    )
                    pcodes = []
                    for child_pcode in pcodes_stations[station_code][adm_level + 1]:
                        pcodes.append(
                            list(
                                adm_gdf[
                                    adm_gdf[f"adm{adm_level+1}_pcode"] == child_pcode
                                ][f"adm{adm_level}_pcode"].unique()
                            )
                        )
                    pcodes = list(set([str(x) for xs in pcodes for x in xs]))
                    if len(pcodes) == 0:
                        print(pcodes_stations[station_code][adm_level + 1])
                        print(adm_gdf[f"adm{adm_level+1}_pcode"].unique())
                        raise ValueError(
                            f"pcodes in district_mapping.csv do not correspond to those in IBF app for adm_level {adm_level}"
                        )
                    pcodes_stations[station_code][adm_level] = pcodes
        # otherwise, calculate based on river maps
        else:
            river_filepath = f"data/updates/rivers.gpkg"
            country_gdf = load.get_adm_boundaries(
                country=country_name, adm_level=country_settings["admin-levels"][0]
            )

            # get geodataframe of rivers
            if not os.path.exists(river_filepath):
                load.get_from_blob(
                    river_filepath,
                    f"{settings.get_setting('blob_storage_path')}/rivers/rivers.gpkg",
                )
            gdf_rivers = gpd.read_file(river_filepath)
            gdf_rivers = gdf_rivers.clip(
                box(*country_gdf.total_bounds)
            )  # clip rivers to country

            # dissolve rivers to avoid overlapping geometries
            gdf_rivers = gpd.GeoDataFrame(geometry=gdf_rivers.geometry.buffer(0.0001))
            res_union = gdf_rivers.overlay(gdf_rivers, how="union")
            gdf_rivers = res_union.dissolve().explode().reset_index(drop=True)
            gdf_rivers.to_file(
                f"data/updates/{country_name}_rivers_dissolved.gpkg", driver="GPKG"
            )

            # create a geodataframe with stations
            gdf_dict = {"stationCode": [], "geometry": []}
            for station in stations:
                gdf_dict["stationCode"].append(station["stationCode"])
                gdf_dict["geometry"].append(Point(station["lon"], station["lat"]))
            gdf_stations = gpd.GeoDataFrame(gdf_dict, crs="EPSG:4326")
            gdf_stations.to_file(
                f"data/updates/{country_name}_stations.gpkg", driver="GPKG"
            )

            # switch stations and rivers to projected CRS
            projected_crs = gdf_stations.estimate_utm_crs()
            gdf_stations = gdf_stations.to_crs(projected_crs)
            gdf_rivers = gdf_rivers.to_crs(projected_crs)

            # create a geodataframe with stations and river(s) which pass by them
            gdf_station_nearest_river = gpd.sjoin_nearest(
                gdf_stations, gdf_rivers
            ).merge(gdf_rivers, left_on="index_right", right_index=True)
            gdf_station_nearest_river["geometry"] = gdf_station_nearest_river[
                "geometry_y"
            ]
            gdf_station_nearest_river = gdf_station_nearest_river.dissolve(
                "stationCode"
            )
            station_river = gpd.GeoDataFrame(
                geometry=gdf_station_nearest_river["geometry"]
            )

            # for each adm level and station, get pcodes of adm divisions intersecting the river(s) passing by the station
            top_adm_level = country_settings["admin-levels"][0]
            for adm_level in country_settings["admin-levels"]:
                adm_gdf = load.get_adm_boundaries(
                    country=country_name, adm_level=adm_level
                )
                adm_gdf = adm_gdf.to_crs(projected_crs)

                for ix, station_river_record in station_river.iterrows():
                    if adm_level == top_adm_level:
                        adm_gdf_station = adm_gdf[
                            station_river_record["geometry"].intersects(
                                adm_gdf.geometry
                            )
                        ]
                    else:
                        adm_gdf_station = adm_gdf[
                            adm_gdf[f"adm{adm_level-1}_pcode"].isin(
                                pcodes_stations[ix][adm_level - 1]
                            )
                        ]
                    pcodes = list(
                        set(adm_gdf_station[f"adm{adm_level}_pcode"].to_list())
                    )
                    if ix not in pcodes_stations.keys():
                        pcodes_stations[ix] = {adm_level: pcodes}
                    else:
                        pcodes_stations[ix][adm_level] = pcodes

        # save thresholds
        if ratios:
            scale_thresholds(
                country_name, ttdus, threshold_stations, pcodes_stations, ratios
            )
        load.save_pipeline_data("threshold", threshold_data, replace_country=True)
        threshold_station_data = StationDataSet(
            country=country_name,
            timestamp=datetime.today(),
        )
        for station in stations:
            if station["stationCode"] not in pcodes_stations.keys():
                pcodes = {}
                for adm_level in reversed(country_settings["admin-levels"]):
                    pcodes[adm_level] = []
                pcodes_stations[station["stationCode"]] = pcodes
            for lead_time in range(1, 8):
                threshold_station_data.upsert_data_unit(
                    ThresholdStationDataUnit(
                        station_code=station["stationCode"],
                        station_name=station["stationName"],
                        lat=station["lat"],
                        lon=station["lon"],
                        pcodes=pcodes_stations[station["stationCode"]],
                        thresholds=threshold_stations[station["stationCode"]],
                    )
                )
        load.save_pipeline_data(
            "threshold-station", threshold_station_data, replace_country=True
        )


def load_threshold_ratios(path: str) -> dict:
    """Ratio per station code and return period, e.g. GloFAS v5 / v4 thresholds"""
    df = pd.read_csv(path, dtype={"station_code": str})
    ratios = {}
    for _, row in df.iterrows():
        ratios.setdefault(row["station_code"], {})[float(row["return_period"])] = float(
            row["ratio"]
        )
    return ratios


def scale_thresholds(
    country_name: str,
    admin_thresholds: list,
    station_thresholds: dict,
    pcodes_stations: dict,
    ratios: dict,
):
    """Scale station and admin division thresholds in place by the threshold ratios.

    A station without a ratio gets the country median; an admin division gets the median of its stations' ratios,
    or the country median if no station maps to it.
    """
    country_ratios = [ratios[code] for code in station_thresholds if code in ratios]
    if not country_ratios:
        raise ValueError(f"No threshold ratios for any station of {country_name}")
    country_median = {
        rp: float(pd.Series([r[rp] for r in country_ratios]).median())
        for rp in RETURN_PERIODS
    }
    missing = [code for code in station_thresholds if code not in ratios]
    if missing:
        print(
            f"{country_name}: no ratios for stations {', '.join(missing)}; using the country median"
        )

    station_ratios = {
        code: ratios.get(code, country_median) for code in station_thresholds
    }
    for code, thresholds in station_thresholds.items():
        station_thresholds[code] = _scale(thresholds, station_ratios[code])

    ratios_per_pcode = {}
    for code, pcodes_per_level in pcodes_stations.items():
        if code not in station_ratios:
            continue
        for adm_level, pcodes in pcodes_per_level.items():
            for pcode in pcodes:
                ratios_per_pcode.setdefault((int(adm_level), pcode), []).append(
                    station_ratios[code]
                )
    for ttdu in admin_thresholds:
        area_ratios = ratios_per_pcode.get((ttdu.adm_level, ttdu.pcode))
        ratio = (
            {
                rp: float(pd.Series([r[rp] for r in area_ratios]).median())
                for rp in RETURN_PERIODS
            }
            if area_ratios
            else country_median
        )
        ttdu.thresholds = _scale(ttdu.thresholds, ratio)
    print(
        f"{country_name}: scaled thresholds of {len(station_thresholds)} stations and {len(admin_thresholds)} "
        f"admin divisions ({len(ratios_per_pcode)} with a station); median 1.5-year ratio {country_median[1.5]:.2f}"
    )


def _scale(thresholds: list, ratio: dict) -> list:
    return [
        Threshold(
            return_period=threshold["return_period"],
            threshold_value=(
                threshold["threshold_value"]
                if threshold["threshold_value"] >= NO_THRESHOLD
                else threshold["threshold_value"] * ratio[threshold["return_period"]]
            ),
        )
        for threshold in thresholds
    ]


if __name__ == "__main__":
    add_flood_thresholds()
