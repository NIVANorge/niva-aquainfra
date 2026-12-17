# aquainfra

# Hydrochemistry analysis workflow

This tool performs river and coastal hydrochemistry analysis for the AquaINFRA workflow.

The workflow contains three selectable processing steps:

- **Interpolation** – generates daily river chemistry time series by filling gaps in observed water-chemistry data.
- **Flux estimation** – calculates daily, monthly, and annual river constituent fluxes using daily chemistry and discharge data.
- **Trend analysis** – performs Mann–Kendall trend tests and Sen's slope estimation for river and marine time series.

Users can run one processing step or combine several steps. All user-configurable settings are supplied through command-line parameters. Users do not need to edit the internal JSON configuration files.
