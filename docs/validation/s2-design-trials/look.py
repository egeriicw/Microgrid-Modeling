import pandas as pd
D="/tmp/claude-0/s/860392299053/scratchpad/s2-design/"
for p in ("resstock","comstock"):
    df=pd.read_parquet(D+f"{p}_PA.parquet")
    df=df[df.location_county=="42101"]
    print(p, len(df), df.model_id.nunique(), df.weight.sum())
    for c in ["building_use","vintage","heating_fuel","heating_system","cooling_system","water_heating_fuel","tenure","stories","dwelling_units","location_puma","location_place","in.sampling_region_id","in.size_bin_id"]:
        if c in df: print(c, df[c].isna().sum(), dict(df[c].value_counts(dropna=False).head(12)))
    print(df[["floor_area","annual_energy.electricity.total","annual_energy.all_fuels.total"]].describe().T)
    est=[c for c in df.columns if c.endswith("__estimated") and df[c].any()]
    print("estimated:",est)
