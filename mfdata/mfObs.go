package mfdata

/*
6mn intra hour example:
  {
    "lat": 47.15,
    "lon": -1.608833,
    "geo_id_insee": "44020001",
    "reference_time": "2025-07-15T10:06:08Z",
    "insert_time": "2025-07-15T10:05:47Z",
    "validity_time": "2025-07-15T10:00:00Z",
    "t": 296.45,
    "td": 286.35,
    "u": 53,
    "dd": 260,
    "ff": 5.9,
    "dxi10": 260,
    "fxi10": 9.3,
    "rr_per": 0,
    "t_10": 292.95,
    "t_20": 293.15,
    "t_50": 292.75,
    "t_100": 290.95,
    "vv": 19990,
    "etat_sol": 0,
    "sss": 0,
    "insolh": 6,
    "ray_glo01": 329500,
    "pres": 101970,
    "pmer": 102270
  }

  hour example
    {
    "lat": 47.15,
    "lon": -1.608833,
    "geo_id_insee": "44020001",
    "reference_time": "2025-07-15T10:10:06Z",
    "insert_time": "2025-07-15T10:04:58Z",
    "validity_time": "2025-07-15T10:00:00Z",
    "t": 296.45,
    "td": 286.35,
 ->   "tx": 296.45,
 ->   "tn": 294.15,
    "u": 53,
 ->   "ux": 58,
 ->   "un": 51,
    "dd": 260,
    "ff": 5.9,
    "dxy": 260,
    "fxy": 5.9,
    "dxi": 260,
    "fxi": 9.3,
    "rr1": 0,
    "t_10": 292.95,
    "t_20": 293.15,
    "t_50": 292.75,
    "t_100": 290.95,
    "vv": 19990,
    "etat_sol": 0,
    "sss": 0,
    "n": 7,
    "insolh": 29,
    "ray_glo01": 1956000,
    "pres": 101970,
    "pmer": 102270
  }
*/

type MF_Obs6min struct {
	Lat           float64 `json:"lat"`            // latitude of station, degrees
	Lon           float64 `json:"lon"`            // longitude of station, degrees
	GeoIDInsee    string  `json:"geo_id_insee"`   // station ID, 8 digits
	ReferenceTime string  `json:"reference_time"` // Time of measure ISO-9601 UTC
	InsertTime    string  `json:"insert_time"`    // Time of insertion in DB ISO-9601 UTC
	ValidityTime  string  `json:"validity_time"`  // ISO-9601 UTC
	T             float64 `json:"t"`              // Temp in Kelvin
	Td            float64 `json:"td"`             // Dew point
	U             int     `json:"u"`              // Relative humidity (%)
	Dd            int     `json:"dd"`             // Dir of Ff (degrees, 0-360)
	Ff            float64 `json:"ff"`             // wind force (10mins average at 10m above ground) m/s
	Dxi10         int     `json:"dxi10"`          // Dir of Fxi10 (degrees)
	Fxi10         float64 `json:"fxi10"`          // Max instant wind force in last 10 mins, 10m above ground (m/s)
	RrPer         float64 `json:"rr_per"`         // rain in last preriod (mm)
	T10           float64 `json:"t_10"`           // under ground temp 10cm, kelvin
	T20           float64 `json:"t_20"`           // under ground temp 20cm, kelvin
	T50           float64 `json:"t_50"`           // under ground temp 50cm, kelvin
	T100          float64 `json:"t_100"`          // under ground temp 100cm, kelvin
	Vv            int     `json:"vv"`             // Horizontal visibility, meters
	EtatSol       float64 `json:"etat_sol"`       // ground state, enum
	Sss           int     `json:"sss"`            // Total snow height, m
	Insolh        int     `json:"insolh"`         // minutes of sun in the period
	RayGlo01      int     `json:"ray_glo01"`      // sun radiation in period, J/m²
	Pres          int     `json:"pres"`           // pressure at station level, pascals
	Pmer          int     `json:"pmer"`           // pressure at sea level, pascals
}

type MF_ObsHour struct {
	MF_Obs6min

	Tx  float64 `json:"tx"`  // Max temp (K)
	Tn  float64 `json:"tn"`  // Min temp (K)
	Ux  int     `json:"ux"`  // Max relative humidity (%)
	Un  int     `json:"un"`  // Min relative humidity (%)
	Dxy int     `json:"dxy"` // Dir of Fxy (degrees)
	Fxy float64 `json:"fxy"` // Max Ff in the hour 10m ASL (m/s)
	Dxi int     `json:"dxi"` // Dir of Fxi (degrees)
	Fxi float64 `json:"fxi"` // Max instant wind in the hour 10m ASL (m/s)
	Rr1 float64 `json:"rr1"` // rain in the hour
	N   int     `json:"n"`   // Nebulosity (octas)
}
