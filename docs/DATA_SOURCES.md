# Scientific data and acquisition

## Product choice

Use [NASA GPM IMERG Final L3 half-hourly V07](https://www.earthdata.nasa.gov/data/catalog/ges-disc-gpm-3imerghh-07), DOI [10.5067/GPM/IMERG/3B-HH/07](https://doi.org/10.5067/GPM/IMERG/3B-HH/07). The gauge-adjusted Final product supports retrospective analysis at 0.1° and retains subdaily event timing. [Final processing latency](https://gpm.nasa.gov/resources/faq/what-determines-latency-imerg) is measured in months. A next-day model using yesterday's Final data would be a retrospective experiment. Operational evaluation would require publication-time-aware inputs.

## Reproducible path

1. Search the [CMR granule API](https://cmr.earthdata.nasa.gov/search/granules.json?short_name=GPM_3IMERGHH&version=07&page_size=1) by product, version and UTC day. Order by filename, then apply sampling and the development cap. Compare source filenames against [Earthdata Search](https://search.earthdata.nasa.gov/search/granules?p=C2723754847-GES_DISC).
2. Use an Earthdata bearer token only for the GES DISC HTTPS download. The client streams a complete global granule to a temporary file, opens its HDF5 header and verifies the required Grid datasets before renaming it. The same checks apply to cached files. Local subsetting saves memory and output space. The full file crosses the network. Only the public test cutout has a pinned SHA-256 checksum.
3. Read Grid/time as seconds from 1980-01-06 00:00:00 UTC. Cross-check filename start and, when present, 1,800-second time bounds. Use the start of the half-open interval as event time.
4. Slice Grid/precipitation in time, longitude, latitude order. Retain original rates and classify missing or invalid measurements. Read Grid/precipitationQualityIndex when present. Keep index values in [0,1] without imposing a quality threshold. See the [NASA specification](https://gpm.nasa.gov/sites/default/files/2024-06/filespec.GPM_.pdf) and [technical documentation](https://gpm.nasa.gov/sites/default/files/2023-07/IMERG_TechnicalDocumentation_final_230713.pdf).
5. Write Snappy-compressed Parquet under the spatial selection hash and UTC date. Save the TOML settings and original source files with each research run.

The [public V07A cutout](https://github.com/ghiggi/gpm_api_test_data/tree/main/granules/cut/RS/V7/IMERG-FR) provided a format check for variable names, time units, array order, fill value and bounds. It is a third-party test asset outside Morocco. The development search returned V07B. Verify that revision on an authenticated file before analysis.

## Geography and coverage

The default box spans 7.8°W to 7.4°W and 33.4°N to 33.8°N. It may include ocean cells. No national mask or region labels have been applied. Treat centres as geographic longitude and latitude in degrees, using EPSG:4326 with explicit x = longitude for future joins.

For Phase 3 evaluate [geoBoundaries](https://www.geoboundaries.org/) MAR ADM1. Freeze the release, licence, checksum and coverage first. Review disputed and excluded territories explicitly. Reproject polygons to EPSG:4326, join on cell centres, and flag unmatched or multiply covered centres before regional statistics. Regional mean rainfall needs area weighting. Summing depths across cells is physically misleading.
