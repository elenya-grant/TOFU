## manual edits to original file

Place wind_rerun_facilities_2026_12_14.csv in TOFU/data/
run ./manual_edits_to_wind_rerun_facilites.ipynb to update the following

- updated columns H through L from parcel_ua_wind_{turbine}_m2 to wind_usable_sqm_{turbine}
- added usable_wind_sqm (max area of all turbines)
- pulled in following columns from original tech potential site list
    "parcel_centroid_latitude",
    "parcel_centroid_longitude",
    "flag_below_1ac",
    "flag_area_outlier",
    "wind_usable_source",
    "parcel_area_m2"
- rename "state" to "SITE_STATE"


original tech potential wind site list located here: 
https://nrel.sharepoint.com/:u:/r/sites/IEDOOnsiteEnergy/TechEconMarket%20Reports/Forms/AllItems.aspx?id=%2Fsites%2FIEDOOnsiteEnergy%2FTechEconMarket%20Reports%2FreV%20Composite%20Layers%2Fwind%5Fturbine%5Fclass%5Fusable%5Farea%5F10%5F6%5F26%2Ezip&parent=%2Fsites%2FIEDOOnsiteEnergy%2FTechEconMarket%20Reports%2FreV%20Composite%20Layers&p=true&share=cQrDJMFdc5lwTbWO%2DwTsLr5cEgUDZvXU760VITMKQvtUvRa%5FGw

wind_rerun_facilities_2026_12_14.csv located here:
https://nrel.sharepoint.com/:u:/r/sites/IEDOOnsiteEnergy/TechEconMarket%20Reports/Forms/AllItems.aspx?id=%2Fsites%2FIEDOOnsiteEnergy%2FTechEconMarket%20Reports%2FreV%20Composite%20Layers%2Fwind%5Fturbine%5Fclass%5Fusable%5Farea%5F10%5F6%5F26%2Ezip&parent=%2Fsites%2FIEDOOnsiteEnergy%2FTechEconMarket%20Reports%2FreV%20Composite%20Layers&p=true&share=cQrDJMFdc5lwTbWO%2DwTsLr5cEgUDZvXU760VITMKQvtUvRa%5FGw