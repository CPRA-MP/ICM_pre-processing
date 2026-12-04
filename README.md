Master Plan Future Scenario Boundary Conditions: Pre-processing Routines
================
Eric D. White, Angelina Freeman, Stacy Calhoun Grosch, W. Ben Roth

------------------------------------------------------------------------

Suggested Citation:

White, E.D., Freeman, A., Calhoun Grosch, S. Roth, W.B.
(2026). 2029 Coastal Master Plan: Future Scenario Boundary Conditions.
Baton Rouge, Louisiana: Coastal Protection and Restoration
Authority.

------------------------------------------------------------------------

## Contents

1.  [Introduction](#10-introduction)
2.  [Sea Level Rise and Tidal Boundary Conditions](#20-sea-level-rise-and-tidal-boundary-conditions)
    -  [Eustatic Sea Level Rise](#21-eustatic-sea-level-rise)
    -  [Tidal Signals in Gulf Waters](#22-tidal-signals-in-gulf-waters)
        -  [Observed Eustatic Sea Level Rise in Gulf Waters](#221-observed-eustatic-sea-level-rise-in-gulf-waters)
        -  [Tide Gauge-specific Subsidence Corrections](#222-tide-gauge-specific-subsidence-corrections)
           -  [Treatment of Vertical Land Motion in Master Plan Modeling](#treatment-of-vertical-land-motion-in-master-plan-modeling)
    -  [Tidal Boundary Conditions with Superimposed Sea Level Rise](#23-tidal-boundary-conditions-with-superimposed-sea-level-rise)
3.  [Air and Water Temperature Boundary Conditions](#30-air-and-water-temperature-boundary-conditions)
    -  [Future Temperature Trends in Coastal LA](#31-future-temperature-trends-in-coastal-la)
    -  [Observed Air Temperature Climate Norms in Coastal Louisiana](#32-observed-air-temperature-climate-norms-in-coastal-louisiana)
    -  [Observed Water Temperature Norms in Riverine and Estuarine Waters](#33-observed-water-temperature-norms-in-riverine-and-estuarine-waters)
    -  [Temperature Boundary Conditions with Superimposed Future Temperature Trends](#34-temperature-boundary-conditions-with-superimposed-future-temperature-trends)
    -  [Potential Evapotranspiration](#35-potential-evapotranspiration)
4.  [Precipitation and Tributary Flow Boundary Conditions](#40-precipitation-and-tributary-flow-boundary-conditions)
    -  [Future Precipitation Wetness Trends in Coastal LA](#41-future-precipitation-wetness-trends-in-coastal-la)
    -  [Observed Precipitation Wetness in Coastal LA](#42-observed-precipitation-wetness-in-coastal-la)

## 1.0 Introduction

ICM-Morph is a relative elevation model of wetland morphology developed
specifically for use in coastal Louisiana. ICM-Morph originated in the
Wetland Morphology model developed for the 2012 Coastal Master Plan and
was subsequently integrated with other models to form the ICM for the
2017 Coastal Master Plan (White et al., 2017).

ICM-Morph updates the elevation of wetlands as a function of subsidence,
erosion and deposition of water bottoms, mineral sediment deposition and
organic matter accretion of vegetated wetlands, marsh edge erosion.
Changes to inundation patterns are then modeled as a result of relative
sea level rise (as modeled by the elevation change model and assumed
rates of eustatic sea level rise). Inundation stress of vegetated marsh
areas may lead to chronic stress and ultimately loss of vegetation and
eventual loss of land to open water. These dynamics will then result in
changing coastal hydrology (as modeled by ICM-Hydro), which in turn
impact vegetation coverage (as modeled by ICM-LAVegMod); vegetation
dynamics subsequently impact organic accretion rates, and the hydrologic
changes impact mineral sediment deposition. Thus, the parsimonious
relative elevation change model is the foundation for the morphological
aspects of the ICM and all other modeling tools used for the development
of the Louisiana Coastal Master Plan.

## 2.0 Sea Level Rise and Tidal Boundary Conditions


### 2.1 Eustatic Sea Level Rise


### 2.2 Tidal Signals in Gulf Waters


#### 2.2.1 Observed Eustatic Sea Level Rise in Gulf Waters


#### 2.2.2 Tide gauge-specific Subsidence Corrections


#### 2.2.2.1 Treatment of Vertical Land Motion in Master Plan Modeling


### 2.3 Tidal Boundary Conditions with Superimposed Sea Level Rise




All of the raster post-processing Fortran source code files are
available on the CPRA Master Plan GitHub site[^1].

## 3.0 Air and Water Temperature Boundary Conditions


### 3.1 Future Temperature Trends in Coastal LA


### 3.2 Observed Air Temperature Climate Norms in Coastal Louisiana


### 3.3 Observed Water Temperature Norms in Riverine and Estuarine Waters


### 3.4 Temperature Boundary Conditions with Superimposed Future Temperature Trends


### 3.5 Potential Evapotranspiration


## 4.0 Precipitation and Tributary Flow Boundary Conditions
Wetness class definition:


### 4.1 Future Precipitation Wetness Trends in Coastal LA

### 4.2 Observed Precipitation Wetness in Coastal LA

<caption>
**Table 1. Observed Average Monthly Precipitation (mm) for Wet/Average/Dry Months from 2006-2024.** *The monthly rainfall totals, in milllimeters, which most closely match these averages were chosen as the representative wet/average/dry month. Years in which the representative monthly rainfall was identified are shown in parantheses.*
</caption>


| **Month** | **Wet** | **Average** | **Dry** | | **Wet-rep** | **Ave-rep** | **Dry-rep**  |
|-----------|---------|-------------|---------|-|-------------|-------------|--------------|
| **Jan**   | 162     | 106         |  68     | | 164 (2017)  | 105 (2011)  |  64 (2022)   |
| **Feb**   | 156     |  94         |  61     | | 160 (2012)  |  91 (2019)  |  67 (2022)   |
| **Mar**   | 165     | 100         |  50     | | 170 (2012)  |  97 (2017)  |  46 (2019)   |
| **Apr**   | 190     | 116         |  63     | | 180 (2016)  | 118 (2014)  |  70 (2022)   |
| **May**   | 204     | 141         |  81     | | 193 (2019)  | 142 (2020)  |  86 (2012)   |
| **Jun**   | 200     | 133         |  88     | | 192 (2019)  | 133 (2018)  |  84 (2011)   |
| **Jul**   | 217     | 174         | 119     | | 217 (2011)  | 169 (2014)  | 128 (2016)   |
| **Aug**   | 274     | 155         |  88     | | 272 (2022)  | 148 (2018)  |  97 (2015)   |
| **Sep**   | 212     | 117         |  64     | | 206 (2008)  | 113 (2014)  |  64 (2022)   |
| **Oct**   | 192     |  91         |  28     | | 194 (2015)  |  84 (2021)  |  36 (2010)   |
| **Nov**   | 135     |  70         |  34     | | 129 (2010)  |  70 (2008)  |  36 (2012)   |
| **Dec**   | 192     | 113         |  77     | | 183 (2006)  | 116 (2014)  |  72 (2011)   |

### 3.2 Landscape Composition/Landtype

Similar to the DEM file, another important dataset for ICM-Morph is the
landscape composition. This refers to the land/water status of each
ICM-Morph pixel. In fact, ICM-Morph does not just differentiate between
land and water, but also further defines the land into: vegetated
wetland, unvegetated wetland, developed land/upland/fastlands, and
flotant marsh (Table 1). Like the DEM, the methodology for developing
the initial conditions version of this file is provided in [Attachment
B1: Landscape Input
Data](http://coastal.la.gov/wp-content/uploads/2023/07/B1_LandscapeInputData_Jul2023_v5.pdf).
This is also a file that is updated at the end of each model year by
ICM-Morph so that the changing landscape will be used as starting
conditions for each subsequent model year.




(+1.7%)
(+2.8%)
(+2.8%)
(-5.2%)
(-5.3%)
(-4.1%)
(+0.0%)
(-0.9%)
(-3.1%)
(+1.2%)
(-4.4%)
(-4.3%)

(-1.0%)
(-2.9%)
(-3.1%)
(+1.2%)
(+0.4%)
(-0.2%)
(-2.9%)
(-4.5%)
(-3.4%)
(-7.5%)
(+0.2%)
(+3.2%)


( -7.4%)
(+10.5%)
( -7.4%)
(+11.3%)
( +5.8%)
( -4.0%)
( +7.4%)
(+10.3%)
( +0.3%)
(+24.9%)
( +4.5%)
( -6.1%)






<caption>

Table 1. Values used in ICM-Morph for landtype classifications.
</caption>

| **Value** | **Landtype**                   |
|-----------|--------------------------------|
| 1         | Vegetated wetland              |
| 2         | Open water                     |
| 3         | Unvegetated wetland/bareground |
| 4         | Developed/upland/fastland      |
| 5         | Flotant marsh                  |

### 3.3 Polders

Leveed areas across the coastal zone were identified and delineated.
These poldered areas were mapped and are provided as an input file. All
ICM-Morph pixels that are located within a poldered area are treated as
developed/upland (landtype=4) and will not have any land change
processes applied to them (with the exception of elevation change due to
deep subsidence, as described below).


![A bar plot of CRMS total accretion compared to ICM total accretion
coastwide average. Active deltaic accretion was greatest, followed by
average delta plain accretion, and lastly average chenier plain
accretion. Average active deltaic accretion included both fresh and
intermediate marsh
values.](https://github.com/CPRA-MP/ICM_Morph/blob/ICM_Morph_scg/ICM-WetlandMorph_Figs/ICM-WetlandMorph-Fig1.png)  
<caption>

**Figure 1.** Calibration of total accretion using three different
quartiles for organic matter accumulation rates.
</caption>

Future improvements to ICM-Morph could allow for the OMAR quartile
selection to be made by model ecoregion, allowing for greater spatial
heterogeneity with how ICM-Morph models organic accretionary processes.
For 2023, all ecoregions are assigned the median OMAR rates based on
Figure 1.


Per the recommendations provided in Baustian et al. (2020), inundation
depth thresholds are calculated for each landscape pixel to determine
whether chronic inundation exists at a given location, which would
result in the inability for vegetated wetland to persist. As stated in
Appendix A of Baustian et al. (2020):

> The upper limit for vegetation occurrence can be defined as occurring
> at the upper bound of the 95th or 99th percentile confidence interval
> of the observed inundation depths, which varies as a function of the
> observed salinity at the same location over the same time frame. More
> specifically, this is the 97.5th and 99.5th quantile, respectively of
> the annual mean depth-salinity data pairs in CRMS from 2010 through
> 2017 and was calculated from a quantile regression analysis (Bolker,
> 2008) using the R statistical software (R Core Team, 2019). The 99.5th
> quantile of the data set was recommended as the water depth limitation
> which varies by salinity for vegetation occurrence. The depth limit,
> DL, at a given salinity, S, is:

$$DL_S = \mu_{depth,S} + Z * \sigma_{depth, S}$$

<div align="right">

<caption>

Eq. 1
</caption>

</div>

$$\mu_{depth,S} = \beta_0 +\beta_1 * S$$

<div align="right">

<caption>

Eq. 2
</caption>

</div>

$$\sigma_{depth, S} = \beta_2 + \beta_3e^{\beta_4*S}$$

<div align="right">

<caption>

Eq. 3
</caption>

</div>

> where a quantile regression was used to determine the mean and
> standard deviation of inundation depths as a function of salinity,
> $\mu_{depth,S}$ and $\sigma_{depth, S}$ , respectively. The upper
> bounds on the 95th and 99th percentile confidence intervals are
> calculated with Z<sub>95</sub> = 1.96 and Z<sub>99.5</sub> = 2.576,
> respectively.

So as to have flexibility with defining the salinity-inundation depth
threshold curve, the parameter values for $\beta_0$, $\beta_1$,
$\beta_2$, $\beta_3$, $\beta_4$, and $Z_{pct}$ are all provided as input
variables (written by **ICM.py** into the input parameters control text
file) read into the program during **preprocessing**. The values
selected by Baustian et al. (2020), representing the 99.5th percentile
regression curve (Figure 2) are provided in Table 4.

<caption>
## 6.0 References

Baustian, M. M., Reed, D., Visser, J., Duke-Sylvester, S., Snedden, G.,
Wang, H., DeMarco, K., Foster-Martinez, M., Sharp, L. A., McGinnis, T.,
& Jarrell, E. (2020). 2023 Coastal Master Plan: Attachment D2:
ICM-Wetlands, Vegetation, and Soil Model Improvements. Version 2.
(p. 90). Baton Rouge, Louisiana: Coastal Protection and Restoration
Authority.

Couvillion, B. R. (2023). 2023 Coastal Master Plan: Attachment B1:
Landscape Input Data. Version 5. (p. 43). Baton Rouge, Louisiana:
Coastal Protection and Restoration Authority.

DeMarco, K., Schoolmaster, D., & Couvillion, B. R. (2023). 2023 Coastal
Master Plan: Attachment D3: ICM-Wetlands – Submerged Aquatic Vegetation
(SAV) Updates. Version 02. (pp. 1-58). Baton Rouge, Louisiana: Coastal
Protection and Restoration Authority.

Fitzpatrick, C., Jankowski, K. L., & Reed, D. (2021). 2023 Coastal
Master Plan: Attachment B3: Determining Subsidence Rates for Use in
Predictive Modeling. Version 3. (p. 71). Baton Rouge, Louisiana: Coastal
Protection and Restoration Authority.

Lindquist, D. C. (2023). 2023 Coastal Master Plan: Attachment C10: 2023
Habitat Suitability Index (HSI) Model. Version 3. (pp. 1-35). Baton
Rouge, Louisiana: Coastal Protection and Restoration Authority.

White, E., Meselhe, E., McCorquodale, A., Couvillion, B., Dong, Z.,
Duke-Sylvester, S. M., & Wang, Y. (2017). 2017 Coastal Master Plan:
Attachment C3-22: Integrated Compartment Model (ICM) Development
(pp. 1–49) \[Version Final\]. Coastal Protection and Restoration
Authority.

[^1]: <https://github.com/CPRA-MP/ICM_MorphRasters>
