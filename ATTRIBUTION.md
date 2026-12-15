# Data Sources & Attribution

`au-fuel-archive` aggregates retail fuel price disclosures from all seven Australian state and territory fuel-reporting schemes alongside daily wholesale Terminal Gate Prices (TGP). Downstream users and redistributors **must** retain the upstream attributions, license declarations, and disclaimers below.

---

## 1. New South Wales (NSW FuelCheck)
- **Custodian:** State of New South Wales (NSW Department of Customer Service / NSW Fair Trading)
- **Source:** FuelCheck V2 API (`https://api.nsw.gov.au`)
- **License:** Creative Commons Attribution 4.0 International (CC BY 4.0)
- **Attribution & Disclaimer:** Contains FuelCheck price and station data provided by the State of New South Wales. Provided on an as-is basis without warranty, and use does not imply endorsement by the NSW Government. Note that some ACT service stations included in the NSW FuelCheck feed are retained with `state = "NSW"` and excluded from Sydney capital-city rollups.

## 2. Tasmania (TAS FuelCheck)
- **Custodian:** Tasmanian Government — Consumer, Building and Occupational Services (CBOS), Department of Justice
- **Source:** FuelCheck V2 API (`?states=TAS` via `https://api.nsw.gov.au`)
- **License:** Creative Commons Attribution 4.0 International (CC BY 4.0)
- **Attribution & Disclaimer:** Contains Tasmanian retail fuel price data published under the Tasmanian FuelCheck scheme and distributed via the NSW FuelCheck V2 platform.

## 3. Victoria (VIC Service Victoria Servo Saver)
- **Custodian:** State Government of Victoria / Service Victoria (ABN 43 381 068 109)
- **Source:** Fair Fuel Open Data / Servo Saver Public API (`https://api.fuel.service.vic.gov.au`)
- **License:** Creative Commons Attribution 4.0 International (CC BY 4.0), subject to the Service Victoria Servo Saver Open Data API Terms and Acceptable Use Policy.
- **Operational Note:** Service Victoria publishes open-data fuel prices with an approximate **24-hour publication lag** and enforces a strict rate limit (maximum 10 requests per 60 seconds).

## 4. Queensland (QLD Fuel Price Reporting)
- **Custodian:** State of Queensland (Queensland Treasury / Department of Energy and Climate)
- **Source:** Queensland Fuel Price Reporting Open Data API (`https://fppdirectapi-prod.fuelpricesqld.com.au`)
- **License:** Creative Commons Attribution 4.0 International (CC BY 4.0)
- **Attribution & Disclaimer:** Contains fuel price data sourced from the Queensland Fuel Price Reporting scheme.

## 5. Western Australia (WA FuelWatch)
- **Custodian:** Government of Western Australia — Department of Local Government, Industry Regulation and Safety (Consumer Protection)
- **Source:** FuelWatch RSS/XML Feeds (`https://www.fuelwatch.wa.gov.au/fuelwatch/fuelWatchRSS`)
- **Statutory Basis & Terms:** Published under the *Petroleum Products Pricing Act 1983* (WA) and Western Australian Crown copyright (**not** CC-BY 4.0).
- **Attribution & Conditions:** Contains FuelWatch price data provided by the Government of Western Australia. Prices are locked daily for 24-hour periods (`today` / `tomorrow` released at 14:30 AWST). Downstream users must comply with WA FuelWatch attribution and non-misrepresentation conditions.

## 6. South Australia (SA CBS Fuel Pricing Information Scheme)
- **Custodian:** State of South Australia — Consumer and Business Services (CBS)
- **Source:** South Australian Fuel Pricing Information Service (SAFPIS / FPPDirect API `https://fppdirectapi-prod.safuelpricinginformation.com.au`)
- **License:** Creative Commons Attribution 4.0 International (CC BY 4.0)
- **Mandatory Verbatim Attribution:**
  > "Based on or contains data provided by the State of South Australia (Consumer and Business Services). Copyright of the State of South Australia."
- **Conditions:** Use of SA data must not imply endorsement by the Government of South Australia and must not be used for unsolicited direct marketing.

## 7. Northern Territory (NT MyFuel NT)
- **Custodian:** Northern Territory of Australia — NT Consumer Affairs (Department of the Attorney-General and Justice)
- **Source:** MyFuel NT Third-Party API (`https://myfuelnt.nt.gov.au`)
- **Statutory Basis & License:** Published under the *Consumer Affairs and Fair Trading Act* (NT) and NT MyFuel Third-Party API terms / Creative Commons Attribution.
- **Attribution:** Contains retail fuel price information sourced from MyFuel NT, Northern Territory Government.

## 8. Wholesale Benchmark: AIP Terminal Gate Prices (TGP)
- **Custodian:** Australian Institute of Petroleum (AIP)
- **Source:** AIP Daily Terminal Gate Prices (`https://aip.com.au/pricing/terminal-gate-prices`)
- **Compiler & Contributors:** Prepared by **ORIMA Research Pty Ltd** from wholesale terminal gate prices contributed by **BP Australia**, **Ampol**, **Viva Energy Australia**, and **ExxonMobil**.
- **Copyright Notice:** `Copyright © Australian Institute of Petroleum (AIP). All Rights Reserved.` (**not** CC-BY 4.0).
- **Scope Note:** AIP publishes national/capital-city weekday Terminal Gate Prices for Unleaded Petrol (`U91`) and Diesel (`DL`) only; weekends, public holidays, and `E10` are not published by AIP and are recorded as `null` in rollups.
