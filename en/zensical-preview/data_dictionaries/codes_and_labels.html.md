# PUDL Code Metadata

The following tables map from codes used in raw data to labels used in the PUDL database. Also included is a table of non-standard codes that are mapped to canonical, standardized codes.

## core\_eia\_\_codes\_averaging\_periods

Code table containing descriptions of categorical codes for the averaging period specified by emissions statutes and regulations for the EIA 860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| NV | never\_to\_exceed | Never to exceed. |
| FM | 5\_min | Five minutes. |
| SM | six\_min | Six minutes. |
| FT | fifteen\_min | Fifteen minutes. |
| OH | one\_hr | One hour. |
| WO | two\_hrs | Two hours. |
| TH | three\_hrs | Three hours. |
| EH | eight\_hrs | Eight hours. |
| DA | one\_day | 24 hours. |
| WA | one\_week | One week. |
| MO | thirty\_days | 30 days. |
| ND | ninety\_days | 90 days. |
| YR | annual | Annual. |
| PS | periodic | Periodic stack testing. |
| DT | defined\_by\_testing | Defined by testing. |
| NS | not\_specified | Not specified. |
| OT | other | Other: specify in schedule 7. |

## core\_eia\_\_codes\_balancing\_authorities

Code table containing descriptions of categorical codes for balancing authorities in EIA 860, EIA 923, and EIA 930.

**Code Mappings**

| code | label | description | report\_timezone | balancing\_authority\_region\_name\_eia | balancing\_authority\_retirement\_date | balancing\_authority\_region\_code\_eia | interconnect\_code\_eia | is\_generation\_only |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| AEC | power\_south\_coop | PowerSouth Energy Cooperative | America/Chicago | Southeast | 2021-09-01 | SE | eastern | False |
| AESO | alberta\_electric\_system\_operator | Alberta Electric System Operator |  | Canada |  | CAN |  | False |
| AECI | associated\_electric\_coop | Associated Electric Cooperative, Inc. | America/Chicago | Midwest |  | MIDW | eastern | False |
| AVA | avista | Avista Corporation | America/Los\_Angeles | Northwest |  | NW | western | False |
| AVRN | avangrid | Avangrid Renewables LLC | America/Los\_Angeles | Northwest |  | NW |  | True |
| AZPS | arizona\_public\_service | Arizona Public Service Company | America/Phoenix | Southwest |  | SW | western | False |
| BANC | northern\_california | Balancing Authority of Northern California | America/Los\_Angeles | California |  | CAL | western | False |
| BCHA | bc\_hydro | British Columbia Hydro and Power Authority |  | Canada |  | CAN |  | False |
| BHBA | black\_hills\_energy | Black Hills Energy | America/Denver | Northwest |  | NW | western | False |
| BPAT | bonneville\_power | Bonneville Power Administration | America/Los\_Angeles | Northwest |  | NW | western | False |
| CHPD | public\_utility\_district\_of\_chelan\_county | Public Utility District No. 1 of Chelan County | America/Los\_Angeles | Northwest |  | NW | western | False |
| CISO | california\_iso | California Independent System Operator | America/Los\_Angeles | California |  | CAL | western | False |
| CEA | chugach\_electric | Chugach Electric Assn Inc | America/Anchorage |  |  |  |  |  |
| CEN | centro\_nacional\_de\_control\_de\_energia | Centro Nacional de Control de Energia |  | Mexico |  | MEX |  | False |
| CFE | comision\_federal\_de\_electricidad | Comisión Federal de Electricidad |  | Mexico | 2018-07-01 | MEX |  | False |
| CPLE | duke\_energy\_progress\_east | Duke Energy Progress East | America/New\_York | Carolinas |  | CAR | eastern | False |
| CPLW | duke\_energy\_progress\_west | Duke Energy Progress West | America/New\_York | Carolinas |  | CAR | eastern | False |
| CSTO | constellation | Constellation Energy Control and Dispatch, LLC |  |  |  |  |  | False |
| CSWS | public\_service\_company\_of\_oklahoma\_and\_southwestern\_electric | American Electric Power Service Corp. As Agent For Public Svc. Co. Of Oklahoma & SW Ele Pwr Co. |  |  |  |  |  | False |
| DEAA | arlington\_valley | Arlington Valley, LLC - AVBA | America/Phoenix | Southwest |  | SW | western | True |
| DOPD | public\_utility\_of\_douglas\_county | PUD No. 1 of Douglas County | America/Los\_Angeles | Northwest |  | NW | western | False |
| DUK | duke\_energy\_carolinas | Duke Energy Carolinas | America/New\_York | Carolinas |  | CAR | eastern | False |
| EDE | empire\_district | The Empire District Electric Company |  |  |  |  |  | False |
| EEI | electric\_energy | Electric Energy, Inc. | America/Chicago | Midwest | 2020-02-29 | MIDW | eastern | False |
| EPE | el\_paso\_electric | El Paso Electric Company | America/Phoenix | Southwest |  | SW | western | False |
| ERCO | electric\_reliability\_council\_of\_texas | Electric Reliability Council of Texas, Inc. | America/Chicago | Texas |  | TEX | ercot | False |
| FMPP | florida\_municipal\_power\_pool | Florida Municipal Power Pool | America/New\_York | Florida |  | FLA | eastern | False |
| FPC | progress\_energy\_florida | Progress Energy Florida | America/New\_York | Florida |  | FLA | eastern | False |
| FPL | florida\_power\_and\_light | Florida Power & Light Company | America/New\_York | Florida |  | FLA | eastern | False |
| GCPD | public\_utility\_grant\_county | Public Utility District No. 2 of Grant County, Washington | America/Los\_Angeles | Northwest |  | NW | western | False |
| GLHB | gridliance | GridLiance (GLHB) | America/Chicago | Midwest | 2022-09-01 | MIDW |  | True |
| GRDA | grand\_river\_dam | Grand River Dam Authority |  |  |  |  |  | False |
| GRID | gridforce\_energy\_management | Gridforce Energy Management, LLC | America/Los\_Angeles | Pacific Northwest |  |  | western | True |
| GRIF | griffith\_energy | Griffith Energy, LLC | America/Phoenix | Southwest | 2023-11-01 | SW | western | True |
| GRIS | gridforce\_south | Gridforce South |  |  |  |  |  | False |
| GRMA | gila\_river\_power | Gila River Power, LLC | America/Phoenix | Southwest | 2018-05-03 | SW | western | True |
| GVL | gainesville\_regional | Gainesville Regional Utilities | America/New\_York | Florida |  | FLA | eastern | False |
| GWA | naturener\_power\_watch | NaturEner Power Watch, LLC (GWA) | America/Denver | Northwest |  | NW | western | True |
| HECO | hawaiian\_electric | Hawaiian Electric Co Inc |  |  |  |  |  | False |
| HGMA | new\_harquahala | New Harquahala Generating Company, LLC - HGBA | America/Phoenix | Southwest |  | SW | western | True |
| HQT | hydro\_quebec | Hydro-Québec TransEnergie |  | Canada |  | CAN |  | False |
| HST | city\_of\_homestead | City of Homestead | America/New\_York | Florida |  | FLA | eastern | False |
| IESO | ontario\_ieso | Ontario Independent Electric System Operator |  | Canada |  | CAN |  | False |
| IID | imperial\_irrigation | Imperial Irrigation District | America/Los\_Angeles | California |  | CAL | western | False |
| INDN | independence\_power\_and\_light | Independence Power & Light (Independence,Missouri) |  |  |  |  |  | False |
| IPCO | idaho\_power | Idaho Power Company | America/Los\_Angeles | Northwest |  | NW | western | False |
| ISNE | iso\_new\_england | ISO New England Inc. | America/New\_York | New England |  | NE | eastern | False |
| JEA | jacksonville\_energy | Jacksonville Energy | America/New\_York | Florida |  | FLA | eastern | False |
| KACY | kansas\_city | Board Of Public Utilities (Kansas City KS) |  |  |  |  |  | False |
| KCPL | kansas\_city\_power\_and\_light | Kansas City Power & Light Company |  |  |  |  |  | False |
| LDWP | los\_angeles\_dept\_of\_water\_and\_power | Los Angeles Department of Water and Power | America/Los\_Angeles | California |  | CAL | western | False |
| LES | lincoln\_electric | Lincoln Electric System |  |  |  |  |  | False |
| LGEE | louisville\_gas\_and\_electric\_and\_kentucky | LG&E and KU Services Company as agent for Louisville Gas and Electric Company and Kentucky Utilities | America/New\_York | Midwest |  | MIDW | eastern | False |
| MHEB | manitoba\_hydro | Manitoba Hydro |  | Canada |  | CAN |  | False |
| MISO | midcontinent\_iso | Midcontinent Independent Transmission System Operator, Inc.. | America/New\_York | Midwest |  | MIDW | eastern | False |
| MPS | kansas\_city\_power\_and\_light\_missouri | KCPL - Greater Missouri Operations |  |  |  |  |  | False |
| NBSO | new\_brunswick\_system\_operator | New Brunswick System Operator |  | Canada |  | CAN |  | False |
| NEVP | nevada\_power | Nevada Power Company | America/Los\_Angeles | Northwest |  | NW | western | False |
| NPPD | nebraska\_public\_power | Nebraska Public Power District |  |  |  |  |  | False |
| NSB | new\_smyrna\_beach | New Smyrna Beach, Utilities Commission of | America/New\_York | Florida | 2020-01-08 | FLA | eastern | False |
| NWMT | northwestern\_energy | NorthWestern Energy (NWMT) | America/Denver | Northwest |  | NW | western | False |
| NYIS | new\_york\_iso | New York Independent System Operator | America/New\_York | New York |  | NY | eastern | False |
| OKGE | oklahoma\_gas\_and\_electric | Oklahoma Gas And Electric Co. |  |  |  |  |  | False |
| OPPD | omaha\_public\_power | Omaha Public Power District |  |  |  |  |  | False |
| OVEC | ohio\_valley | Ohio Valley Electric Corporation | America/New\_York | Mid-Atlantic | 2018-12-01 | MIDA | eastern | False |
| PACE | pacificorp\_east | PacifiCorp - East | America/Denver | Northwest |  | NW | western | False |
| PACW | pacificorp\_west | PacifiCorp - West | America/Los\_Angeles | Northwest |  | NW | western | False |
| PGE | portland\_general\_electric | Portland General Electric Company | America/Los\_Angeles | Northwest |  | NW | western | False |
| PJM | pjm\_interconnection | PJM Interconnection, LLC | America/New\_York | Mid-Atlantic |  | MIDA | eastern | False |
| PNM | public\_service\_company\_of\_new\_mexico | Public Service Company of New Mexico | America/Phoenix | Southwest |  | SW | western | False |
| PSCO | public\_service\_company\_of\_colorado | Public Service Company of Colorado | America/Denver | Northwest |  | NW | western | False |
| PSEI | pugent\_sound\_energy | Puget Sound Energy | America/Los\_Angeles | Northwest |  | NW | western | False |
| SC | south\_carolina\_public\_service | South Carolina Public Service Authority | America/New\_York | Carolinas |  | CAR | eastern | False |
| SCEG | south\_carolina\_electric\_and\_gas | South Carolina Electric & Gas Company | America/New\_York | Carolinas |  | CAR | eastern | False |
| SCL | seattle\_city\_light | Seattle City Light | America/Los\_Angeles | Northwest |  | NW | western | False |
| SEC | seminole\_electric\_coop | Seminole Electric Cooperative | America/New\_York | Florida |  | FLA | eastern | False |
| SECI | sunflower\_electric\_power | Sunflower Electric Power Corporation |  |  |  |  |  | False |
| SEPA | southeastern\_power | Southeastern Power Administration | America/Chicago | Southeast |  | SE | eastern | True |
| SOCO | southern\_company\_services | Southern Company Services, Inc. - Trans | America/Chicago | Southeast |  | SE | eastern | False |
| SPA | southwestern\_power | Southwestern Power Administration | America/Chicago | Central |  | CENT | eastern | False |
| SPC | saskatchewan\_power\_corporation | Saskatchewan Power Corporation |  | Canada |  | CAN |  | False |
| SPRM | city\_utilities\_of\_springfield | City Utilities Of Springfield, MO |  |  |  |  |  | False |
| SPS | southwestern\_public\_service | Southwestern Public Service Co. (Xcel Energy) |  |  |  |  |  | False |
| SRP | salt\_river\_project | Salt River Project | America/Phoenix | Southwest |  | SW | western | False |
| SWPP | southwest\_power\_pool | Southwest Power Pool | America/Chicago | Central |  | CENT | eastern | False |
| SWPW | southwest\_power\_pool\_west | Southwest Power Pool West | America/Denver | Northwest |  | NW | western | False |
| TAL | city\_of\_tallahassee | City of Tallahassee | America/New\_York | Florida |  | FLA | eastern | False |
| TEC | tampa\_electric | Tampa Electric Company | America/New\_York | Florida |  | FLA | eastern | False |
| TEPC | tuscon\_electric\_power | Tucson Electric Power Company | America/Phoenix | Southwest |  | SW | western | False |
| TIDC | turlock\_irrigation\_district | Turlock Irrigation District | America/Los\_Angeles | California |  | CAL | western | False |
| TPWR | city\_of\_tacoma | City of Tacoma, Department of Public Utilities, Light Division | America/Los\_Angeles | Northwest |  | NW | western | False |
| TVA | tennessee\_valley\_authority | Tennessee Valley Authority | America/Chicago | Tennessee |  | TEN | eastern | False |
| WACM | western\_area\_power\_mountain | Western Area Power Administration - Rocky Mountain Region | America/Phoenix | Northwest | 2026-04-01 | NW | western | False |
| WALC | western\_area\_power\_southwest | Western Area Power Administration - Desert Southwest Region | America/Phoenix | Southwest |  | SW | western | False |
| WAUE | western\_area\_power\_east | Western Area Power Administration - Upper Great Plains East |  |  |  |  |  | False |
| WAUW | western\_area\_power\_west | Western Area Power Administration UGP West | America/Denver | Northwest | 2026-04-01 | NW | western | False |
| WFEC | western\_farmers\_electric\_coop | Western Farmers Electric Cooperative |  |  |  |  |  | False |
| WR | westar\_energy | Westar Energy |  |  |  |  |  | False |
| WWA | naturener\_wind | NaturEner Wind Watch, LLC | America/Denver | Northwest |  | NW | western | True |
| YAD | alcoa\_power\_yadkin | Alcoa Power Generating, Inc. - Yadkin Division | America/New\_York | Carolinas |  | CAR | eastern | True |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| CA | CISO |
| CI | CISO |
| CP | CPLE |
| DU | DUK |
| EP | EPE |
| ER | ERCO |
| IP | IPCO |
| IS | ISNE |
| MI | MISO |
| NE | NEVP |
| NVE | NEVP |
| NY | NYIS |
| PJ | PJM |
| PS | PSCO |
| SE | SEC |
| SR | SRP |
| SW | SWPP |
| TEN | TVA |
| TEX | ERCO |
| TIC | TIDC |
| TID | TIDC |

## core\_eia\_\_codes\_boiler\_generator\_assn\_types

Code table containing descriptions of categorical codes for boiler-generator associations in the EIA 860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| A | actual | An actual boiler generator association. |
| T | theoretical | A theoretical boiler generator association. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| t | T |
| a | A |

## core\_eia\_\_codes\_boiler\_status

Code table containing descriptions of categorical codes for boiler status in the EIA 860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| CN | cancelled | Cancelled (previously reported as “planned”). |
| CO | under\_construction | A new unit under construction. |
| OP | operating | In commercial service or out of service less than 365 days. |
| OS | out\_of\_service | Out of service for 365 days or longer. |
| PL | planned | Expected to go into commercial service within 10 years. |
| RE | retired | No longer in service and not expected to be returned to service. |
| SB | standby | Standby or inactive reserve; i.e., not normally used, but available for service |
| SC | cold\_standby | Cold standby or reserve; deactivated (usually requires 3 to 6 months to reactivate) |
| TS | test | Operating under test conditions (not in commercial service) |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| op | OP |
| re | RE |
| OA | OP |
| IP | CN |
| R | RE |
| P | PL |
| V | CO |
| ts | TS |
| os | OS |

## core\_eia\_\_codes\_boiler\_types

Code table containing descriptions of categorical codes for boiler regulatory types in the EIA 860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| D | nps\_post\_1971 | Standards of Performance for fossil-fuel fired steam boilers for which construction began after August 17, 1971. |
| Da | nps\_post\_1978 | Standards of Performance for fossil-fuel fired steam boilers for which construction began after September 18, 1978. |
| Db | nps\_post\_1984 | Standards of Performance for fossil-fuel fired steam boilers for which construction began after June 19, 1984. |
| Dc | nps\_small\_units | Standards of Performance for small industrial-commercial-institutional steam generating units. |
| N | not\_covered | Not covered under New Source Performance Standards. |

## core\_eia\_\_codes\_coalmine\_types

Code table containing descriptions of categorical codes for coalmines reported as fuel sources in the EIA-923.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| P | preparation\_plant | A coal preparation plant. |
| S | surface | A surface mine. |
| U | underground | An underground mine. |
| US | underground\_and\_surface | Both an underground and surface mine with most coal extracted from underground |
| SU | surface\_and\_underground | Both an underground and surface mine with most coal extracted from surface |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| p | P |
| U/S | US |
| S/U | SU |
| Su | S |

## core\_eia\_\_codes\_contract\_types

Code table containing descriptions of categorical codes for fuel supply contracts reported in EIA-923.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| C | contract | Fuel received under a purchase order or contract with a term of one year or longer. Contracts with a shorter term are considered spot purchases |
| NC | new\_contract | Fuel received under a purchase order or contract with duration of one year or longer, under which deliveries were first made during the reporting month |
| S | spot\_purchase | Fuel obtained through a spot market purchase |
| T | tolling\_agreement | Fuel received under a tolling agreement (bartering arrangement of fuel for generation) |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| N | NC |

## core\_eia\_\_codes\_cooling\_system\_types

Code table containing descriptions of categorical codes for cooling systems.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| DC | dry\_cooling | Dry (air) cooling system |
| H | hybrid\_non\_specified | Hybrid (non-specified) |
| HRC | hybrid\_wet\_dry | Hybrid: cooling pond(s) or canal(s) with dry cooling |
| HRF | hybrid\_forced\_draft\_dry | Hybrid: forced draft cooling tower(s) with dry cooling |
| HRI | hybrid\_induced\_draft\_dry | Hybrid: induced draft cooling tower(s) with dry cooling |
| O | once\_through\_non\_specified | Once through (non-specified) |
| O + R | once\_through\_non\_specified\_and\_recirculating\_non\_specified | Once through (non-specified) and Recirculating (non-specified) |
| OC | once\_with\_pond | Once through with cooling pond(s) |
| OF | once\_fresh | Once through, fresh water |
| ON | once\_without\_pond | Once through without cooling pond(s) |
| OS | once\_saline | Once through, saline water |
| R | recirculating\_non\_specified | Recirculating (non-specified) |
| RC | recirculating\_pond | Recirculating with cooling pond(s) or canal(s) |
| RF | recirculating\_forced\_draft | Recirculating with forced draft cooling tower(s) |
| RI | recirculating\_induced\_draft | Recirculating with induced draft cooling tower(s) |
| RN | recirculating\_natural\_draft | Recirculating with natural draft cooling tower(s) |
| HT | helper\_tower | Helper tower |
| OT | other | Other |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| RECIRCULATING WITH INDUCED DRAFT COOLING TOWER | RI |
| DRY (AIR) COOLING SYSTEM | DC |
| ONCE THROUGH WITHOUT COOLING POND(S) OR CANAL(S) | ON |
| RECIRCULATING WITH COOLING PONDS | RC |
| RECIRCULATING | R |
| RECIRCULATING WITH NATURAL DRAFT COOLING TOWER | RN |
| ONCE THROUGH | O |
| ONCE THROUGH WITH COOLING PONDS | OC |
| HYBRID: RECIRCULATING WITH INDUCED DRAFT COOLING TOWER(S) WITH DRY COOLING | HRI |
| ONCE THROUGH AND RECIRCULATING | O + R |
| RECIRCULATING WITH FORCED DRAFT COOLING TOWER | RF |
| HYBRID (DRY AND WET COOLING) | H |
| OTHER - SPECIFY IN FOOTNOTE | OT |
| HYBRID: RECIRCULATING WITH FORCED DRAFT COOLING TOWER(S) WITH DRY COOLING | HRF |

## core\_eia\_\_codes\_cooling\_tower\_types

Code table containing descriptions of categorical codes for cooling towers.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| MD | mechanical\_dry | Mechanical draft, dry process |
| MW | mechanical\_wet | Mechanical draft, wet process |
| ND | natural\_dry | Natural draft, dry process |
| NW | natural\_wet | Natural draft, wet process |
| WD | combo\_wet\_dry | Combination wet and dry process |
| OT | other | Other |

## core\_eia\_\_codes\_cooling\_water\_sources

Code table containing descriptions of categorical codes for cooling water sources in EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| SW | surface\_water | Surface Water (ex: river, canal, bay) |
| GW | ground\_water | Ground Water (ex: aquifer, well) |
| PD | plant\_discharge | Plant Discharge Water (ex: wastewater treatment plant discharge) |
| OT | other | Other (specify in SCHEDULE 7) |

## core\_eia\_\_codes\_cooling\_water\_types

Code table containing descriptions of categorical codes for cooling water.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BR | brackish\_water | Brackish water |
| FR | fresh\_water | Fresh water |
| BE | reclaimed\_water | Reclaimed water (ex: treated wastewater effluent) |
| SA | saline\_water | Saline water |
| OT | other | Other |

## core\_eia\_\_codes\_emission\_control\_equipment\_types

Code table containing descriptions of categorical codes for emissions control equipment installed on a boiler.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| ACI | activated\_carbon\_injection | Activated carbon injection system |
| BP | baghouse\_pulse | Baghouse (fabric filter), pulse |
| BR | baghouse\_reverse\_air | Baghouse (fabric filter), reverse air |
| BS | baghouse\_shake\_deflate | Baghouse (fabric filter), shake and deflate |
| CD | circulating\_dry\_scrubber | Circulating dry scrubber |
| DSI | dry\_sorbent\_injection | Dry sorbent (powder) injection type |
| EC | electrostatic\_cold\_conditioned | Electrostatic precipitator, cold side, with flue gas conditioning |
| EH | electrostatic\_hot\_conditioned | Electrostatic precipitator, hot side, with flue gas conditioning |
| EK | electrostatic\_cold\_unconditioned | Electrostatic precipitator, cold side, without flue gas conditioning |
| EW | electrostatic\_hot\_unconditioned | Electrostatic precipitator, hot side, without flue gas conditioning |
| JB | wet\_scrubber\_jet\_bubbling | Jet bubbling reactor (wet) scrubber |
| LIJ | lime\_injection | Lime injection |
| LNB | low\_nox\_burner | Low NOx burner |
| MA | wet\_scrubber\_mechanical | Mechanically aided type (wet) scrubber |
| MC | multiple\_cyclone | Multiple cyclone |
| OT | other | Other |
| PA | wet\_scrubber\_packed | Packed type (wet) scrubber |
| SC | single\_cyclone | Single cyclone |
| SD | spray\_dryer | Spray dryer type / dry FGD / semi-dry FGD |
| SN | selective\_noncatalytic\_reduction | Selective noncatalytic reduction |
| SP | wet\_scrubber\_spray | Spray type (wet) scrubber |
| SR | selective\_catalytic\_reduction | Selective catalytic reduction |
| TR | wet\_scrubber\_tray | Tray type (wet) scrubber |
| VE | wet\_scrubber\_venturi | Venturi type (wet) scrubber. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| SR-2 | SR |
| sn | SN |
| LN | LNB |
| DP | DSI |
| SNCR | SN |

## core\_eia\_\_codes\_energy\_sources

Code table containing descriptions of categorical codes for energy sources reported to EIA.

**Code Mappings**

| code | label | fuel\_units | min\_fuel\_mmbtu\_per\_unit | max\_fuel\_mmbtu\_per\_unit | fuel\_group\_eia | fuel\_derived\_from | fuel\_phase | fuel\_type\_code\_pudl | description |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| AB | agricultural\_byproducts | short\_tons | 7.0 | 18.0 | renewable | biomass | solid | waste | Agricultural by-products |
| ANT | anthracite | short\_tons | 22.0 | 28.0 | fossil | coal | solid | coal | Anthracite coal |
| BFG | blast\_furnace\_gas | mcf | 0.07 | 0.12 | fossil | gas | gas | gas | Blast furnace gas |
| BIT | bituminous\_coal | short\_tons | 20.0 | 29.0 | fossil | coal | solid | coal | Bituminous coal |
| BLQ | black\_liquor | short\_tons | 10.0 | 14.0 | renewable | biomass | liquid | waste | Black liquor |
| DFO | distillate\_fuel\_oil | barrels | 5.5 | 6.2 | fossil | petroleum | liquid | oil | Distillate fuel oil, including diesel, No. 1, No. 2, and No. 4 fuel oils |
| GEO | geothermal |  |  |  | renewable | other |  | other | Geothermal |
| JF | jet\_fuel | barrels | 5.0 | 6.0 | fossil | petroleum | liquid | oil | Jet fuel |
| KER | kerosene | barrels | 5.6 | 6.1 | fossil | petroleum | liquid | oil | Kerosene |
| LFG | landfill\_gas | mcf | 0.3 | 0.6 | renewable | biomass | gas | waste | Landfill gas |
| LIG | lignite | short\_tons | 10.0 | 14.5 | fossil | coal | solid | coal | Lignite coal |
| MSB | municipal\_solid\_waste\_biogenic | short\_tons | 9.0 | 12.0 | renewable | biomass | solid | waste | Municipal solid waste (biogenic) |
| MSN | municipal\_solid\_nonbiogenic | short\_tons | 9.0 | 12.0 | fossil | petroleum | solid | waste | Municipal solid waste (non-biogenic) |
| MSW | municipal\_solid\_waste | short\_tons | 9.0 | 12.0 | renewable | biomass | solid | waste | Municipal solid waste (all types) |
| MWH | electricity\_storage | mwh |  |  | other | other |  | other | Electricity used for electricity storage |
| NG | natural\_gas | mcf | 0.8 | 1.1 | fossil | gas | gas | gas | Natural gas |
| NUC | nuclear |  |  |  | other | other |  | nuclear | Nuclear, including uranium, plutonium, and thorium |
| OBG | other\_biomass\_gas | mcf | 0.36 | 1.6 | renewable | biomass | gas | waste | Other biomass gas, including digester gas, methane, and other biomass gasses |
| OBL | other\_biomass\_liquid | barrels | 3.5 | 4.0 | renewable | biomass | liquid | waste | Other biomass liquids |
| OBS | other\_biomass\_solid | short\_tons | 8.0 | 25.0 | renewable | biomass | solid | waste | Other biomass solids |
| OG | other\_gas | mcf | 0.32 | 3.3 | fossil | other | gas | gas | Other gas |
| OTH | other |  |  |  | other | other |  | other | Other |
| PC | petroleum\_coke | short\_tons | 24.0 | 30.0 | fossil | petroleum | solid | coal | Petroleum coke |
| PG | propane\_gas | mcf | 2.5 | 2.75 | fossil | petroleum | gas | gas | Gaseous propane |
| PUR | purchased\_steam |  |  |  | other | other |  | other | Purchased steam |
| RC | refined\_coal | short\_tons | 20.0 | 29.0 | fossil | coal | solid | coal | Refined coal |
| RFO | residual\_fuel\_oil | barrels | 5.7 | 6.9 | fossil | petroleum | liquid | oil | Residual fuel oil, including Nos. 5 & 6 fuel oils and bunker C fuel oil |
| SC | coal\_synfuel | short\_tons |  |  | fossil | coal | solid | coal | Coal synfuel. Coal-based solid fuel that has been processed by a coal synfuel plant, and coal-based fuels such as briquettes, pellets, or extrusions, which are formed from fresh or recycled coal and binding materials. |
| SG | syngas\_other | mcf |  |  | fossil | other | gas | gas | Synthetic gas, other than coal-derived |
| SGC | syngas\_coal | mcf | 0.2 | 0.3 | fossil | coal | gas | gas | Coal-derived synthesis gas |
| SGP | syngas\_petroleum\_coke | mcf | 0.2 | 1.1 | fossil | petroleum | gas | gas | Synthesis gas from petroleum coke |
| SLW | sludge\_waste | short\_tons | 10.0 | 16.0 | renewable | biomass | liquid | waste | Sludge waste |
| SUB | subbituminous\_coal | short\_tons | 15.0 | 20.0 | fossil | coal | solid | coal | Sub-bituminous coal |
| SUN | solar |  |  |  | renewable | other |  | solar | Solar |
| TDF | tire\_derived\_fuels | short\_tons | 16.0 | 32.0 | other | other | solid | waste | Tire-derived fuels |
| WAT | water |  |  |  | renewable | other |  | hydro | Water at a conventional hydroelectric turbine, and water used in wave buoy hydrokinetic technology, current hydrokinetic technology, and tidal hydrokinetic technology, or pumping energy for reversible (pumped storage) hydroelectric turbine |
| WC | waste\_coal | short\_tons | 6.5 | 16.0 | fossil | coal | solid | coal | Waste/Other coal, including anthracite culm, bituminous gob, fine coal, lignite waste, waste coal. |
| WDL | wood\_liquids | barrels | 8.0 | 14.0 | renewable | biomass | liquid | waste | Wood waste liquids excluding black liquor, including red liquor, sludge wood, spent sulfite liquor, and other wood-based liquids |
| WDS | wood\_solids | short\_tons | 7.0 | 18.0 | renewable | biomass | solid | waste | Wood/Wood waste solids, including paper pellets, railroad ties, utility poles, wood chips, park, and wood waste solids |
| WH | waste\_heat |  |  |  | other | other |  | other | Waste heat not directly attributed to a fuel source. WH should only be reported when the fuel source is undetermined, and for combined cycle steam turbines that do not have supplemental firing. |
| WND | wind |  |  |  | renewable | other |  | wind | Wind |
| WO | waste\_oil | barrels | 3.0 | 5.8 | fossil | petroleum | liquid | oil | Waste/Other oil, including crude oil, liquid butane, liquid propane, naptha, oil waste, re-refined motor oil, sludge oil, tar oil, or other petroleum-based liquid wastes |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| BL | BLQ |
| HPS | WAT |
| ng | NG |
| WOC | WC |
| OW | WO |
| WT | WND |
| H2 | OG |
| OOG | OG |
| Sun | SUN |
| sub | SUB |
| PV | SUN |

## core\_eia\_\_codes\_environmental\_equipment\_manufacturers

Code table containing descriptions of categorical codes for manufacturers of boilers and environmental control equipment in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| AA | advanced\_air\_technologies | Advanced Air Technologies |
| AB | advanced\_burnertechnologies | Advanced Burner Technologies |
| ABB | abb\_environmental\_systems | ABB Environmental Systems |
| AC | advanced\_combustion\_technology | Advanced Combustion Technology |
| AEE | aee\_von\_roll | AEE Von Roll |
| AES | alliant\_environmental\_solutions | Alliant Environmental Solutions |
| AI | aalborg\_industries | Aalborg Industries |
| AL | alstom | Alstom |
| AM | american\_air\_filter | American Air Filter |
| AN | andritz | Andritz |
| AP | airpol | AirPol |
| API | air\_pollution\_industries | Air Polution Industries |
| AS | american\_shack | American Shack |
| AT | applied\_thermal\_systems | Applied Thermal Systems |
| AU | applied\_utility\_systems | Applied Utility Systems (AUS) |
| AX | amerex\_industries | Amerex Industries |
| AZ | alzeta | Alzeta |
| BC | babcock\_borsig\_power | Babcock Borsig Power |
| BE | bact\_engineering | Bact Engineering |
| BI | bleco\_industries | Bleco Industries |
| BL | bechtel\_corporation | Bechtel Corporation |
| BM | bloom | Bloom |
| BMD | burns\_mcdonnell | Burns & McDonnell |
| BO | bionomics | Bionomics |
| BPC | belco\_pollution\_control | Belco Pollution Control |
| BPE | babcock\_power\_environmental\_inc | Babcock Power Environmental Inc (BPEI) |
| BR | bros | BROS |
| BT | belco\_technologies | Belco Technologies |
| BW | babcock\_wilcox | Babcock and Wilcox |
| CA | chiyoda | Chiyoda |
| CB | clyde\_bergeman\_eec | Clyde Bergeman EEC |
| CC | chemico | Chemico |
| CE | combustion\_engineering | Combustion Engineering |
| CM | combustion\_components\_associates\_inc | Combustion Components Associates Inc |
| CMI | cmi | CMI |
| CN | coen | Coen |
| CO | combustion\_equipment | Combustion Equipment |
| CSI | combustion\_solutions\_inc | Combustion Solutions Inc |
| CT | callidus\_technologies | Callidus Technologies |
| DA | delta\_conveying\_systems | Delta Conveying Systems |
| DB | deutsche\_babcock | Deutsche-Babcock |
| DC | ducon | Ducon |
| DD | damper\_design\_inc | Damper Design Inc |
| DJ | de\_jong\_coen\_bv | De Jong Coen bv |
| DL | deltak | Deltak |
| DM | davey\_mckee | Davey McKee |
| DQ | duquense | Duquense Light Company & Energy Systems Associates |
| DS | doosan | Doosan |
| DV | davis | Davis |
| DX | deltex | Deltex |
| EA | eagle\_air | Eagle Air |
| EC | econotherm | Econotherm |
| EE | environmental\_engineering | Environmental Engineering |
| EEC | environmental\_elements\_corp | Environmental Elements Corporation |
| EG | energy\_environmental\_research\_corp | Energy and Environmental Research Corp (EER) |
| EI | entollter\_inc | Entollter Inc |
| EL | electric\_power\_technologies | Electric Power Technologies |
| EP | epri | EPRI |
| EPI | energy\_products\_idaho | Energy Products of Idaho |
| ER | eerie\_city\_iron\_works | Eerie City Iron Works |
| ET | entek | Entek |
| ETE | entropy\_technology | Entropy Technology and Environmental Consultants (ETEC Inc) |
| FB | faber | Faber |
| FL | flakt\_inc | Flakt Inc |
| FM | fmc | FMC |
| FN | forney | Forney |
| FT | fuel\_tech\_inc | Fuel Tech Inc |
| FW | foster\_wheeler | Foster Wheeler |
| GE | general\_electric | General Electric |
| GF | grafwolff | Grafwolff |
| GR | ge\_energy | GE Energy and Environmental Research Corp (GEEER) |
| GT | gotaverken | Gotaverken |
| HA | hamon | Hamon |
| HL | holman | Holman |
| HT | hitachi | Hitachi |
| IC | international\_combustion\_ltd | International Combustion Limited |
| ID | indeck | Indeck |
| IH | in\_house\_design | In house design |
| IHI | ishikawajima\_harima | Ishikawajima-Harima Heavy Industries (IHI Corp) |
| IS | innovative\_steam\_technology | Innovative Steam Technology |
| JO | joy\_manufacturing | Joy Manufacturing |
| JZ | john\_zink\_todd\_combustion | John Zink Todd Combustion/Todd Combustion |
| KC | korea\_cottrell | Korea Cottrell |
| KE | m\_w\_kellogg | M. W. Kellogg |
| KL | keeler\_dorr\_oliver | Keeler Dorr Oliver |
| KP | kvaerner\_pulping | Kvaerner Pulping |
| KR | krebs\_engineers | Krebs Engineers |
| KW | kawasaki\_heavy\_industries | Kawaski Heavy Industries |
| LLB | lurgi\_lentjes\_bischoff | Lurgi Lentjes Bischoff |
| MB | mitsui\_babcock | Mitsui-Babcock |
| MC | macrotek | Macrotek |
| ME | mitchell\_engineering | Mitchell Engineering |
| MG | mcgill\_air\_clean | McGill Air Clean |
| MI | mitsubishi\_heavy\_industries | Mitsubishi Heavy Industries |
| MK | merrick\_industries | Merrick Industries |
| MT | mobotec | Mobotec |
| MX | marselex | Marselex |
| NB | nebraska\_boiler | Nebraska Boiler |
| NC | natcom\_inc | Natcom Inc |
| NE | nei | NEI |
| NL | noell\_inc | Noell Inc |
| NM | nem | NEM |
| NPA | neptune\_airpol | Neptune Airpol |
| NSP | nsp | NSP |
| NT | nooter\_erickson | Nooter Erickson |
| OT | other | Other (specify in a Footnote on SCHEDULE 7, COMMENTS) |
| PA | procedair | Procedair |
| PB | peabody | Peabody |
| PI | power\_and\_industrial | Power and Industrial |
| PL | pillard | Pillard |
| PPC | ppc\_industries | PPC Industries |
| PR | pyro\_power | Pyro Power |
| PS | peerless\_manufacturing\_co | Peerless Manufacturing Company |
| PU | pure\_air | Pure Air |
| PX | phoenix\_combustion | Phoenix Combustion |
| RC | research\_cottrell | Research Cottrell |
| RD | rodenhuis\_verloop | Rodenhuis and Verloop |
| RI | riley | Riley |
| RJ | rjm | RJM |
| RR | rolls\_royce | Rolls Royce |
| RS | riley\_stoker | Riley-Stoker/Riley Power |
| RV | rv\_industries | RV Industries |
| SB | smartburn | SmartBurn |
| SC | southern\_co | Southern Company |
| SHU | saarberg\_holter\_umweltechnick | Saarberg-Holter Umweltechnick GmbH |
| SK | schenck\_weigh\_feeders | Schenck Weigh Feeders |
| SM | smoot\_co | Smoot Company |
| ST | sterling | Sterling |
| SW | siemens\_westinghouse | Siemens-Westinghouse |
| TC | turbosonic | Turbosonic |
| TEC | thermal\_equipment\_corp | Thermal Equipment Corporation |
| TH | thyssen\_cea | Thyssen/CEA |
| TK | turbotak | Turbotak |
| TM | tampella\_power\_corp | Tampella Power Corporation |
| TP | tempala\_power | Tempala Power |
| TS | toshiba | Toshiba |
| UE | utility\_engineering | Utility Engineering |
| UM | united\_mcgill | United McGill |
| UO | universal\_oil\_products | Universal Oil Products |
| VO | vogt | Vogt Machine Company/Vogt Power |
| WAP | wheelabrator\_air\_pollution\_control | Wheelabrator Air Pollution Control |
| WE | westinghouse | Westinghouse |
| WG | weigl\_engineering | Weigl Engineering |
| WI | wickes | Wickes |
| ZC | zeeco | Zeeco |
| ZN | zurn | Zurn |

## core\_eia\_\_codes\_firing\_types

Code table containing descriptions of categorical codes for boiler firing types in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| CB | cell\_burner | A boiler with a cell burner. |
| CY | cyclone\_firing | A cyclone-fired boiler. |
| DB | duct\_burner | A boiler with a duct burner. |
| FB | fluidized\_bed\_firing | A boiler with fluidized bed firing (circulating fluidized bed, bubbling fluidized bed). |
| SS | stoker | A stoker-fired boiler (spreader, vibrating Gate, slinger). |
| TF | tangential\_firing | A boiler with tangential, concentric or corner firing. |
| VF | vertical\_firing | A vertical or arch-fired boiler. |
| WF | wall\_fired | A wall-fired boiler (opposed wall, rear wall, front wall, side wall). |
| OT | other | Other: specify in Schedule 7. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| AF | VF |
| CF | TF |
| FF | WF |
| OF | WF |
| RF | WF |
| SF | WF |

## core\_eia\_\_codes\_fuel\_transportation\_modes

Code table containing descriptions of categorical codes for fuel transportation modes reported in the EIA-860 and EIA-923.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| GL | great\_lakes | Shipments of coal moved to consumers via the Great Lakes. These shipments are moved via the Great Lakes coal loading docks. |
| OP | onsite\_production | Fuel is produced on-site, making fuel shipment unnecessary. |
| RR | rail | Shipments of fuel moved to consumers by rail (private or public/commercial). Included is coal hauled to or away from a railroad siding by truck if the truck did not use public roads. |
| RV | river | Shipments of fuel moved to consumers via river by barge. Not included are shipments to Great Lakes coal loading docks, tidewater piers, or coastal ports. |
| PL | pipeline | Shipments of fuel moved to consumers by pipeline |
| SP | slurry\_pipeline | Shipments of coal moved to consumers by slurry pipeline. |
| TC | tramway\_conveyor | Shipments of fuel moved to consumers by tramway or conveyor. |
| TP | tidewater\_port | Shipments of coal moved to Tidewater Piers and Coastal Ports for further shipments to consumers via coastal water or ocean. |
| TR | truck | Shipments of fuel moved to consumers by truck. Not included is fuel hauled to or away from a railroad siding by truck on non-public roads. |
| WT | other\_waterway | Shipments of fuel moved to consumers by other waterways. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| TK | TR |
| tk | TR |
| tr | TR |
| WA | WT |
| wa | WT |
| CV | TC |
| cv | TC |
| rr | RR |
| pl | PL |
| rv | RV |
| RT | TR |

## core\_eia\_\_codes\_fuel\_types\_agg

Code table containing descriptions of categorical codes for aggregated fuel types used in the Annual Energy Review or Monthly Energy Review.

**Code Mappings**

| code | description |
| --- | --- |
| SUN | Solar PV and thermal |
| COL | Coal |
| DFO | Distillate Petroleum |
| GEO | Geothermal |
| HPS | Hydroelectric Pumped Storage |
| HYC | Hydroelectric Conventional |
| MLG | Biogenic Municipal Solid Waste and Landfill Gas |
| NG | Natural Gas |
| NUC | Nuclear |
| OOG | Other Gases |
| ORW | Other Renewables |
| OTH | Other (including Nonbiogenic Municipal Solid Waste) |
| PC | Petroleum Coke |
| RFO | Residual Petroleum |
| WND | Wind |
| WOC | Waste Coal |
| WOO | Waste Oil |
| WWW | Wood and Wood Waste |

## core\_eia\_\_codes\_mercury\_compliance\_strategies

Code table containing descriptions of categorical codes for compliance strategies used to control mercury in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BH | baghouse | Baghouse (fabric filter). After 2011, values use more specific columns BS, BP, BR. |
| BS | baghouse\_shake\_deflate | Baghouse (fabric filter), shake and deflate. |
| BP | baghouse\_pulse | Baghouse (fabric filter), pulse. |
| BR | baghouse\_reverse\_air | Baghouse (fabric filter), reverse air. |
| CD | circulating\_dry\_scrubber | Circulating dry scrubber. |
| SD | spray\_dryer | Spray dryer type / dry FGD / semi-dry FGD. |
| DS | dry\_scrubber | Dry scrubber. Generic categorical column from pre-2013 data. |
| WS | wet\_scrubber | Wet scrubber. Generic categorical column from pre-2013 data. |
| DSI | dry\_sorbent\_injector | Dry sorbent (powder) injection type. |
| ACI | activated\_carbon\_injection | Activated carbon injection system. |
| LIJ | lime\_injection | Lime injection. |
| EP | electrostatic\_precipitator | Electrostatic precipitator. After 2011, values use more specific columns EC, EH, EK, EW. |
| EC | ec\_cold\_side\_w\_fg\_cond | Electrostatic precipitator, cold side, with flue gas conditioning. |
| EH | ec\_hot\_side\_w\_fg\_cond | Electrostatic precipitator, hot side, with flue gas conditioning. |
| EK | ec\_cold\_side\_wo\_fg\_cond | Electrostatic precipitator, cold side, without flue gas conditioning. |
| EW | ec\_hot\_side\_wo\_fg\_cond | Electrostatic precipitator, hot side, without flue gas conditioning. |
| FGD | flue\_gas\_desulfurization | Flue gas desulfurization (pre-2013 only.) |
| JB | jet\_bubbling\_reactor | Jet bubbling reactor (wet) scrubber. |
| MA | mechanically\_aided\_scrubber | Mechanically aided type (wet) scrubber. |
| PA | packed\_type\_scrubber | Packed type (wet) scrubber. |
| SP | spray\_type\_scrubber | Spray type (wet) scrubber. |
| TR | tray\_type\_scrubber | Tray type (wet) scrubber. |
| VE | venturi | Venturi type (wet) scrubber. |
| OT | other | Other: specify in schedule 7. |
| ND | not\_determined | Not determined at this time. |

## core\_eia\_\_codes\_momentary\_interruptions

Code table containing descriptions of categorical codes for utility definitions of momentary service interruptions.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| L | less\_than\_1\_minute | Respondent defines a momentary interruption as less than 1 minute. |
| F | less\_than\_5\_minutes | Respondent defines a momentary interruption as less than 5 minutes. |
| O | other | Respondent defines a momentary interruption using some other criteria. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| 5 | F |

## core\_eia\_\_codes\_nox\_compliance\_strategies

Code table containing descriptions of categorical codes for compliance strategies used to control nitrogen oxide in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| AA | advanced\_overfire\_air | Advanced overfire air. |
| BF | biased\_firing | Biased firing (alternative burners). |
| CF | fluidized\_bed\_combustor | Fluidized bed combustor. |
| FR | flue\_gas\_recirculation | Flue gas recirculation. |
| FU | fuel\_reburning | Fuel reburning. |
| H2O | water\_injection | Water injection. |
| LA | low\_excess\_air | Low excess air. |
| LN | low\_nox\_burner | Low NOx burner. |
| NH3 | ammonia\_injection | Ammonia injection. |
| NC | no\_change | No change in historic operation of unit anticipated. |
| ND | not\_determined | Not determined at this time. |
| OV | overfire\_air | Overfire air. |
| RP | repower\_unit | Repower unit. |
| SC | slagging | Slagging. |
| SN | noncatalytic\_reduction | Selective noncatalytic reduction. |
| SR | catalytic\_reduction | Selective catalytic reduction. |
| STM | steam\_injection | Steam injection. |
| UE | decrease\_utilization | Decrease utilization; rely on energy conservation and/or improved efficiency. |
| OT | other | Other: specify in Schedule 7. |
| BO | out\_of\_service | Burner out of service. |
| MS | meeting\_standard | Boiler currently meeting standard. |
| NP | no\_plans | No plans to control. |
| SE | seeking\_revision | Seeking revision of government regulation. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| H2 | H2O |
| NH | NH3 |
| ST | STM |
| ln | LN |

## core\_eia\_\_codes\_nox\_control\_status

Code table containing descriptions of categorical codes for the operational status of nitrogen oxide control units associated with boilers in the EIA-860 data.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| CN | cancelled | Cancelled (previously reported as planned) |
| CO | under\_construction | A new unit under construction. |
| OP | operating | In commercial service or out of service less than 365 days. |
| OS | out\_of\_service | Out of service for 365 days or longer. |
| OZ | ozone\_season | Operating during the ozone season. |
| PL | planned | Planned. |
| RE | retired | No longer in service and not expected to be returned to service. |
| SB | standby | Standby or inactive reserve. |
| SC | cold\_standby | Cold standby or reserve. |
| TS | test | Operating under test conditions. |
| NC | no\_plans | No plans to control. |

## core\_eia\_\_codes\_nox\_units

Code table containing descriptions of categorical codes for units of measurement for nitrogen oxide in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| NH | lbs\_per\_hour | Pounds of nitrogen oxides emitted per hour. |
| NL | declining\_level | Annual nitrogen oxides emission level less than a level in a previous year. |
| NM | ppm\_stack\_gas | Parts per million of nitrogen oxides in stack gas. |
| NO | ambient\_air\_quality | Ambient air quality concentration of nitrogen oxides (parts per million). |
| NP | lbs\_per\_mmbtu\_fuel | Pounds of nitrogen oxides per mmbtu in fuel. |
| OT | other | Other: specify in schedule 7. |

## core\_eia\_\_codes\_operational\_status

Code table containing descriptions of categorical codes for operational status reported to EIA.

**Code Mappings**

| code | label | description | operational\_status |
| --- | --- | --- | --- |
| CN | cancelled | Cancelled, but previously reported as 'planned' | proposed |
| CO | under\_construction | New unit under construction. | proposed |
| IP | indefinitely\_postponed | Planned new indefinitely postponed, or no longer in resource plan | proposed |
| L | planned\_approvals\_pending | Not under construction but site preparation could be underway | proposed |
| OA | out\_of\_service\_short\_term | Was not used for some or all of the reporting period but is expected to be returned to service in the next calendar year. | existing |
| OP | operating | Operating (in commercial service or out of service within 365 days). For generators, this means in service (commercial operation) and producing some electricity. Includes peaking units that are run on an as needed (intermittent or seasonal) basis. | existing |
| OS | out\_of\_service\_long\_term | Was not used for some or all of the reporting period and is NOT expected to be returned to service in the next calendar year. | existing |
| OT | other | proposed | proposed |
| OZ | operate\_during\_ozone\_season | Operated only during the ozone season (May through September). Only used for emissions equipment. | existing |
| P | planned\_approvals\_not\_initiated | Planned for installation but regulatory approvals not initiated; Not under construction | proposed |
| PL | planned | Planned (expected to go into commercial service within 10 years) | proposed |
| RE | retired | No longer in service and not expected to be returned to service. | retired |
| SB | standby | Standby/Backup. Available for service but not normally used (has little or no generation during the year) for this reporting period. Includes old code BU from 2004-2006. | existing |
| SC | standby\_col | Cold Standby (Reserve); deactivated. Usually requires 3 to 6 months to reactivate | existing |
| T | planned\_approvals\_received | Regulatory approvals received. Not under construction but site preparation could be underway | proposed |
| TS | construction\_complete | Construction complete, but not yet in commercial operation (including low power testing of nuclear units). Operating under test conditions. | proposed |
| U | under\_construction\_less\_than\_half\_complete | Under construction, less than or equal to 50 percent complete (based on construction time to date of operation) | proposed |
| V | under\_construction\_more\_than\_half\_complete | Under construction, more than 50 percent complete (based on construction time to date of operation) | proposed |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| (L) Regulatory approvals pending. Not under construction | L |
| (OA) Out of service but expected to return to service in next calendar year | OA |
| (OP) Operating | OP |
| (OS) Out of service and NOT expected to return to service in next calendar year | OS |
| (OT) Other | OT |
| (P) Planned for installation, but regulatory approvals not initiated | P |
| (SB) Standby/Backup: available for service but not normally used | SB |
| (T) Regulatory approvals received. Not under construction | T |
| (TS) Construction complete, but not yet in commercial operation | TS |
| (U) Under construction, less than or equal to 50 percent complete | U |
| (V) Under construction, more than 50 percent complete | V |
| BU | SB |

## core\_eia\_\_codes\_particulate\_compliance\_strategies

Code table containing descriptions of categorical codes for compliance strategies used to control particulate matter in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BO | out\_of\_service | Burner out of service. |
| FR | flue\_gas\_recirculation | Flue gas recirculation. |
| LA | low\_excess\_air | Low excess air. |
| LN | low\_nox\_burner | Low NOx burner. |
| MS | meeting\_standard | Boiler currently meeting standard. |
| NC | no\_plans | No plans to control. |
| OV | overfire\_air | Overfire air. |
| OT | other | Other: specify in Schedule 7. |
| SE | seeking\_revision | Seeking revision of government regulation. |

## core\_eia\_\_codes\_particulate\_units

Code table containing descriptions of categorical codes for units of measurement for particulate matter in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| OP | pct\_opacity | Percent of opacity. |
| PB | lbs\_per\_mmbtu\_fuel | Pounds of particulate matter per million Btu in fuel. |
| PC | grains\_per\_cf\_stack\_gas | Grains of particulate matter per standard cubic foot of stack gas. |
| PG | lbs\_per\_thousand\_lbs\_stack\_gas | Pounds of particulate matter per thousand pounds of stack gas. |
| PH | lbs\_per\_hour | Pounds of particulate matter emitted per hour. |
| UG | mcg\_per\_m3 | Micrograms of particulate matter per cubic meter. |
| OT | other | Other: specify in schedule 7. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| DP | PB |

## core\_eia\_\_codes\_prime\_movers

Code table containing descriptions of categorical codes for prime movers reported in the EIA-860 and EIA-923.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BA | battery\_storage | Energy Storage, Battery |
| BT | binary\_cycle\_turbine | Turbines Used in a Binary Cycle. Including those used for geothermal applications |
| CA | combined\_cycle\_steam\_turbine | Combined-Cycle, Steam Turbine Part |
| CC | combined\_cycle\_total | Combined-Cycle, Total Unit |
| CE | compressed\_air\_storage | Energy Storage, Compressed Air |
| CP | concentrated\_solar\_storage | Energy Storage, Concentrated Solar Power |
| CS | combined\_cycle\_single\_shaft | Combined-Cycle Single-Shaft Combustion Turbine and Steam Turbine share of single |
| CT | combined\_cycle\_combustion\_turbine | Combined-Cycle Combustion Turbine Part |
| ES | other\_storage | Energy Storage, Other (Specify on Schedule 9, Comments) |
| FC | fuel\_cell | Fuel Cell |
| FW | flywheel\_storage | Energy Storage, Flywheel |
| GT | gas\_combustion\_turbine | Combustion (Gas) Turbine. Including Jet Engine design |
| HA | hydrokinetic\_axial\_flow | Hydrokinetic, Axial Flow Turbine |
| HB | hydrokinetic\_wave\_buoy | Hydrokinetic, Wave Buoy |
| HK | hydrokinetic\_other | Hydrokinetic, Other |
| HY | hydraulic\_turbine | Hydraulic Turbine. Including turbines associated with delivery of water by pipeline. |
| IC | internal\_combustion | Internal Combustion (diesel, piston, reciprocating) Engine |
| OT | other | Other |
| PS | pumped\_storage | Energy Storage, Reversible Hydraulic Turbine (Pumped Storage) |
| PV | solar\_pv | Solar Photovoltaic |
| ST | steam\_turbine | Steam Turbine. Including Nuclear, Geothermal, and Solar Steam (does not include Combined Cycle). |
| UNK | unknown | Unknown prime mover. |
| WS | wind\_offshore | Wind Turbine, Offshore |
| WT | wind\_onshore | Wind Turbine, Onshore |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| ic | IC |
| WY | WT |

## core\_eia\_\_codes\_regulations

Code table containing descriptions of categorical codes for levels of statutes and codes under which boilers operate in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| FD | federal | The most stringent applicable statute or regulation determining the pollutant's control standards for this boiler is federal. |
| ST | state | The most stringent applicable statute or regulation determining the pollutant's control standards for this boiler is state-level. |
| LO | local | The most stringent applicable statute or regulation determining the pollutant's control standards for this boiler is local. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| St | ST |

## core\_eia\_\_codes\_reporting\_frequencies

Code table containing descriptions of categorical codes for the reporting frequencies used by entities (plants, generators, boilers and prime-mover/energy-source's) in the EIA-923.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| A | annual | The respondent only provides an annual total(s) for this record via the EIA-923 annual survey form. Any monthly data in this record is estimated based on the respondent's reported annual total(s) and power plants with similar characteristics to this plant. |
| M | monthly | The respondent provides monthly values for this record and does so via the EIA-923 monthly survey form. |
| AM | monthly\_annual | The respondent provides monthly values for this record, but does so once per year via the EIA-923 annual survey form. |

## core\_eia\_\_codes\_sector\_consolidated

Code table containing descriptions of categorical codes for EIA consolidated NAICS sectors.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| 1 | electric\_utility | Traditional regulated electric utilities. |
| 2 | ipp\_non\_cogen | Independent power producers which are not cogenerators. |
| 3 | ipp\_cogen | Independent power producers which are cogenerators, but whose primary business purpose is the same of electricity to the public. |
| 4 | commercial\_non\_cogen | Commercial non-cogeneration facilities that produce electric power, are connected to the grid, and can sell power to the public. |
| 5 | commercial\_cogen | Commercial cogeneration facilities that produce electric power, are connected to the grid, and can sell power to the public. |
| 6 | industrial\_non\_cogen | Industrial non-cogeneration facilities that produce electric power, are connected to the grid, and can sell power to the public. |
| 7 | industrial\_cogen | Industrial cogeneration facilities that produce electric power, are connected to the grid, and can sell power to the public |

## core\_eia\_\_codes\_so2\_compliance\_strategies

Code table containing descriptions of categorical codes for compliance strategies used to control sulfur dioxide in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BO | out\_of\_service | Burner out of service. |
| CF | fluidized\_bed\_combustor | Fluidized bed combustor. |
| CU | control\_unit | Control unit under Phase I extension plan. |
| FR | flue\_gas\_recirculation | Flue gas recirculation. |
| IF | flue\_gas\_desulfurization | Use flue gas desulfurization unit or other SO2 control process (specify the specific type of equipment in Schedule 6A). |
| LA | low\_excess\_air | Low excess air. |
| LN | low\_nitrogen\_oxide\_burner | Low nitrogen oxide burner. |
| MS | meeting\_standard | Currently meeting standard. |
| RP | repower\_unit | Repower unit. |
| SS | lower\_sulfur\_fuel | Switch to lower sulfur fuel. |
| SU | substitution\_unit | Designate Phase II unit(s) as substitution unit(s). |
| TU | transfer\_unit | Transfer unit under Phase I extension plan. |
| UC | compensating\_units | Decrease utilization - designate Phase II unit(s) as compensating unit(s). |
| UE | conservation\_efficiency | Decrease utilization - rely on energy conservation and/or improved efficiency. |
| US | sulfur\_free\_generators | Decrease utilization - designate sulfur-free generators to compensate. |
| UP | purchase\_power | Decrease utilization - purchase power. |
| WA | allowances | Allocated allowances and purchase allowances. |
| OT | other | Other: specify in schedule 7. |
| OV | overfire\_air | Overfire air. |
| SE | seeking\_revision | Seeking revision of government regulation. |
| ND | not\_determined | Not determined at this time. |
| NP | no\_plans | No plans to control. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| NC | NP |

## core\_eia\_\_codes\_so2\_units

Code table containing descriptions of categorical codes for units of measurement for sulfur dioxide in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| DC | ambient\_air\_quality | Ambient air quality concentration of sulfur dioxide (parts per million). |
| DH | lbs\_per\_hour | Pounds of sulfur dioxide emitted per hour. |
| DL | declining\_level | Annual sulfur dioxide emission level less than a level in a previous year. |
| DM | stack\_gas\_ppm | Parts per million of sulfur dioxide in stack gas. |
| DP | lbs\_dioxide\_per\_mmbtu\_fuel | Pounds of sulfur dioxide per million Btu in fuel. |
| SB | lbs\_sulfur\_per\_mmbtu\_fuel | Pounds of sulfur per million Btu in fuel. |
| SR | pct\_efficiency | Percent sulfur removal efficiency (by weight). |
| SU | pct\_content | Percent sulfur content of fuel (by weight). |
| OT | other | Other: specify in schedule 7. |

## core\_eia\_\_codes\_sorbent\_types

Code table containing descriptions of categorical codes for flue gas desulfurization sorbent types used in EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| AF | alkaline\_fly\_ash | Alkaline fly ash |
| AM | ammonia | Ammonia |
| CC | calcium\_carbide | Calcium carbide slurry |
| CEF | ce\_filtrate | CE filtrate |
| CSH | caustic\_sodium\_hydroxide | Caustic sodium hydroxide |
| DB | dibasic\_acid\_assisted | Dibasic acid assisted |
| DL | dolomitic\_limestone | Dolomitic limestone |
| LA | lime\_alkaline\_fly\_ash | Lime and alkaline fly ash |
| LF | limestone\_alkaline\_fly\_ash | Limestone and alkaline fly ash |
| LI | lime\_slacked\_hydrated | Lime, slacked lime or hydrated lime |
| LS | limestone | Limestone, dolomitic limestone or calcium carbonate |
| MO | magnesium\_oxide | Magnesium oxide |
| OT | other | Other (specify in Schedule 7) |
| SA | sodium\_salt | Soda ash, sodium bicarbonate, sodium carbonate, sodium formate, or soda liquid |
| SB | sodium\_bicarbonate | Sodium bicarbonate |
| SC | sodium\_carbonate | Sodium carbonate |
| SF | sodium\_formate | Sodium formate |
| SL | soda\_liquid | Soda liquid |
| SS | sodium\_sulfite | Sodium sulfite |
| TR | trona | Trona |
| TW | treated\_wastewater | Treated wastewater |
| W | water | Water |
| WT | water\_or\_treated\_wastewater | Water or treated wastewater. Selected only if no other sorbent is used. |

**Fixed Codes**

| Non Standard Code | Standard Code |
| --- | --- |
| CS | CSH |
| CE | CEF |

## core\_eia\_\_codes\_steam\_plant\_types

Code table containing descriptions of categorical codes for steam plants in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| 1 | steam\_over\_100mw | Plants with combustible-fueled steam-electric generators with a sum of 100 MW or more steam-electric nameplate capacity (including combined cycle steam-electric generators with duct firing). |
| 2 | steam\_between\_10mw\_and\_100mw | Plants with combustible-fueled steam-electric generators with a sum of 10 MW or more but less than 100 MW steam-electric nameplate capacity (including combined cycle steam-electric generators with duct firing). |
| 3 | nuclear\_over\_100mw | Plants with nuclear fueled generators, combined cycle steam-electric generators without duct firing and solar thermal electric generators using a steam cycle with a sum of 100 MW or more steam-electric nameplate capacity. |
| 4 | non\_steam | Plants with non-steam fueled electric generators (wind, PV, geothermal, fuel cell, combustion turbines, IC engines, etc.) and electric generators not meeting conditions of categories above. |

## core\_eia\_\_codes\_storage\_enclosure\_types

Code table containing descriptions of categorical codes for energy storage enclosures.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| BL | building | Building |
| CS | containerized\_stationary | Containerized Stationary |
| CT | containerized\_transportable | Containerized Transportable |
| OT | other | Other |

## core\_eia\_\_codes\_storage\_technology\_types

Code table containing descriptions of categorical codes for energy storage technologies.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| ECC | electro\_chemical\_capacitor | Electro-chemical Capacitor |
| FLB | flow\_battery | Flow Battery |
| LIB | lithium\_ion\_battery | Lithium-ion Battery |
| MAB | metal\_air\_battery | Metal Air Battery |
| NAB | sodium\_based\_battery | Sodium Based Battery |
| NIB | nickel\_based\_battery | Nickel Based Battery |
| OTH | other | Other |
| PBB | lead\_acid\_battery | Lead-acid Battery |

## core\_eia\_\_codes\_wet\_dry\_bottom

Code table containing descriptions of categorical codes for boiler bottoms in the EIA-860.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| W | wet\_bottom | A boiler with slag tanks that are installed at furnace throat to contain and remove molten ash from the furnace. |
| D | dry\_bottom | A boiler with no slag tanks at furnace throat area, where the throat area is clear, and bottom ash drops through the throat to the bottom ash water hoppers. |

## core\_eia\_\_codes\_wind\_quality\_class

Code table containing descriptions of categorical codes for wind quality classes.

**Code Mappings**

| code | label | description | wind\_speed\_avg\_ms | extreme\_fifty\_year\_gust\_ms | turbulence\_intensity\_a | turbulence\_intensity\_b |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | high\_wind | Class 1 - High Wind. | 10.0 | 70.0 | 0.21 | 0.18 |
| 2 | medium\_wind | Class 2 - Medium Wind. | 8.5 | 59.6 | 0.226 | 0.191 |
| 3 | low\_wind | Class 3 - Low Wind. | 7.5 | 52.5 | 0.24 | 0.2 |
| 4 | very\_low\_wind | Class 4 - Very Low Wind. | 6.0 | 42.0 | 0.27 | 0.22 |

## core\_ferc1\_\_codes\_power\_purchase\_types

Code table containing descriptions of categorical codes for electric power purchase types.

**Code Mappings**

| code | label | description |
| --- | --- | --- |
| AD | adjustment | Out-of-period adjustment. Use this code for any accounting adjustments or 'true-ups' for service provided in prior reporting years. Provide an explanation in a footnote for each adjustment. |
| EX | electricity\_exchange | Exchanges of electricity. Use this category for transactions involving a balancing of debits and credits for energy, capacity, etc. and any settlements for imbalanced exchanges. |
| IF | intermediate\_firm | Intermediate-term firm service. The same as LF service expect that 'intermediate-term' means longer than one year but lessthan five years. |
| IU | intermediate\_unit | Intermediate-term service from a designated generating unit. The same as LU service expect that "intermediate-term" means longer than one year but less than five years. |
| LF | long\_firm | Long-term firm service. "Long-term" means five years or longer and "firm" means that service cannot be interrupted for economic reasons and is intended to remain reliable even under adverse conditions (e.g., the supplier must attempt to buy emergency energy from third parties to maintain deliveries of LF service). This category should not be used for long-term firm service firm service which meets the definition of RQ service. For all transaction identified as LF, provide in a footnote the termination date of the contract defined as the earliest date that either buyer or seller can unilaterally get out of the contract. |
| LU | long\_unit | Long-term service from a designated generating unit. "Long-term" means five years or longer. The availability and reliability of service, aside from transmission constraints, must match the availability and reliability of the designated unit. |
| OS | other\_service | Other service. Use this category only for those services which cannot be placed in the above-defined categories, such as all non-firm service regardless of the Length of the contract and service from designated units of Less than one year. Describe the nature of the service in a footnote for each adjustment. |
| RQ | requirement | Requirements service. Requirements service is service which the supplier plans to provide on an ongoing basis (i.e., the supplier includes projects load for this service in its system resource planning). In addition, the reliability of requirement service must be the same as, or second only to, the supplier’s service to its own ultimate consumers. |
| SF | short\_firm | Short-term service. Use this category for all firm services, where the duration of each period of commitment for service is one year or less. |

## core\_pudl\_\_codes\_data\_maturities

Code table containing descriptions of categorical codes for maturity levels of data records. Some data sources report less-than-final data. PUDL sometimes includes this data, but use at your own risk.

**Code Mappings**

| code | description |
| --- | --- |
| final | Data that has been reviewed and validated by the publishing agency, and is considered to be in its final form. Note that even final data is subject to later revision, sometimes years after the fact. |
| provisional | An early draft of final release data, that has not yet been fully reviewed or validated by the publishing agency. Should be used with caution. E.g. Early Release versions of the complete annual EIA-860 and EIA-923 data. |
| monthly\_update | Data that is updated monthly throughout the year, but that is not monthly in resolution. Should be used with caution, as it may be revised when incorporated into final annual reporting. E.g. the generator attributes reported in the EIA-860m. |
| incremental\_ytd | Incremental releases of data with sub-annual resolution. Should be used with caution, as in many cases not all respondents are required to report at sub-annual frequency, meaning data coverage may not be complete. This data is also likely to be revised prior to its final annual release. E.g. the EIA-923 monthly or FERC Form 1 quarterly data releases. |

## core\_rus\_\_codes\_fuel\_types

Code table containing descriptions of categorical codes for fuel types in RUS.

**Code Mappings**

| code | description |
| --- | --- |
| 1 | Biomass - biodiesel |
| 3 | Biomass - other |
| 4 | Biomass - waste |
| 5 | Biomass - wood |
| 7 | Hybrid |
| 8 | Hydro |
| 9 | Methane - landfill gas |
| 10 | Methane - waste |
| 11 | Solar - hot water/heating |
| 12 | Solar - photovoltaic |
| 13 | Solar - thermal generation |
| 14 | Wind |
| 15 | Other |
| 16 | Renewable Energy Credit |
| 17 | Blended |

## core\_rus\_\_codes\_investment\_types

Code table containing descriptions of categorical codes for investment types.

**Code Mappings**

| code | description |
| --- | --- |
| 1 | Non-Utility Property (Net) |
| 2 | Investments in Associated Organizations |
| 3 | Investments In Economic Development Projects |
| 4 | Other Investments |
| 5 | Special Funds |
| 6 | Cash – General |
| 7 | Special Deposits |
| 8 | Temporary Investments |
| 9 | Accounts & Notes Receivable – Net |
| 10 | Commitments to Invest Within 12 Months but not Actually Purchased |
| 11 | Total Investments (1 thru 10) |
