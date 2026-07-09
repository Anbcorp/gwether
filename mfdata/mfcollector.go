package mfdata

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	rrd "github.com/anbcorp/gwether/rrd"
	"github.com/carlmjohnson/requests"
)

const (
	MF_API = "https://public-api.meteofrance.fr/public/DPObs/v1/station"
)

var TOKEN string

func init() {
	TOKEN = os.Getenv("GWETHER_MF_TOKEN")
	if TOKEN == "" {
		log.Fatal("GWETHER_MF_TOKEN environment variable is not set")
	}
}

type MFStation struct {
	Id   int
	Desc string
}

func NewMFStation(id int, desc string) MFStation {
	var S MFStation
	S.Id = id
	S.Desc = desc
	return S
}

type MFCollector struct {
	Stations   []MFStation
	rrdUpdater *rrd.RRDUpdater
}

func NewMFCollector(stations []int, rrdUpdater *rrd.RRDUpdater) MFCollector {
	var C MFCollector
	C.rrdUpdater = rrdUpdater

	for _, id := range stations {
		C.Stations = append(C.Stations, NewMFStation(id, ""))
	}

	return C
}

func (mfc MFCollector) getStationDataHour(stationID int, token string) (MF_ObsHour, error) {
	return mfc.getStationData(stationID, "horaire", token)
}

func (mfc MFCollector) getStationData6min(stationID int, token string) (MF_ObsHour, error) {
	return mfc.getStationData(stationID, "infrahoraire-6m", token)
}

func (mfc MFCollector) getStationData(stationID int, apicall string, token string) (MF_ObsHour, error) {
	var data []MF_ObsHour

	//  'https://public-api.meteofrance.fr/public/DPObs/v1/station/horaire?id_station=44020001&format=json'
	url := fmt.Sprintf("%s/%s?id_station=%d&format=json", MF_API, apicall, stationID)
	err := requests.URL(url).Accept("application/json").Header("apikey", token).ToJSON(&data).Fetch(context.Background())
	if err != nil {
		log.Printf("Error fetching data: %v", err)

		return MF_ObsHour{}, err
	}

	return data[0], nil
}

func (mfc MFCollector) Run() {
	for st := range mfc.Stations {
		data, err := mfc.getStationData6min(mfc.Stations[st].Id, TOKEN)
		if err != nil {
			log.Printf("Error fetching station data: %v", err)
			continue
		}
		log.Print(mfc.Stations[st].Desc, data.ValidityTime, " - ", data.T-273.15)

		rrdFileName := fmt.Sprintf("%s-%d.rrd", "MFStation", mfc.Stations[st].Id)
		rrdUpdater := mfc.rrdUpdater.GetUpdater(rrdFileName)

		log.Printf("Updating RRD file: %s with temperature: %f at time: %s", rrdFileName, data.T-273.15, data.ValidityTime)
		var validityTime time.Time
		validityTime, err = time.Parse(time.RFC3339, data.ValidityTime)
		if err != nil {
			log.Printf("Error parsing validity time: %v", err)
			continue
		}
		if err := rrdUpdater.Update(validityTime.Unix(), data.T-273.15); err != nil {
			log.Printf("Error updating RRD: %v", err)
		}
		/*data := mfc.getStationData6min("44020001", TOKEN)
		log.Print("Bougenais Tempé:", data.ValidityTime, " - ", data.T-273.15)
		data = mfc.getStationData6min("44109012", TOKEN)
		log.Print("Ville temp:", data.ReferenceTime, " - ", data.T-273.15)*/
	}
}
