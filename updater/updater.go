package updater

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/ziutek/rrd"
)

// Updater connects to an MQTT broker, subscribes to rtl_433 events, and
// updates the corresponding RRD files as events arrive.
type Updater struct {
	Broker   string
	RrdDir   string
	Username string
	Password string
	Debug    bool

	client     mqtt.Client
	updaters   map[string]*rrd.Updater
	updatersMu sync.RWMutex
}

func New(broker, rrdDir, username, password string, debug bool) *Updater {
	return &Updater{
		Broker:   broker,
		RrdDir:   rrdDir,
		Username: username,
		Password: password,
		Debug:    debug,
		updaters: make(map[string]*rrd.Updater),
	}
}

// var nonASCIIOrUpperRegexp = regexp.MustCompile(`[^a-z0-9]+`)
func (u *Updater) sanitize(s string) string {
	s = strings.ToLower(s)
	// TODO: Sanitize properly for 'correct' ascii filenames
	// s = nonASCIIOrUpperRegexp.ReplaceAllString(s, "")
	if u.Debug {
		log.Printf("Sanitized model: %s", s)
	}
	return s
}

func (u *Updater) getUpdater(rrdFile string) *rrd.Updater {
	u.updatersMu.RLock()
	rrdUpdater, exists := u.updaters[rrdFile]
	u.updatersMu.RUnlock()

	if exists {
		if u.Debug {
			log.Printf("Reusing updater for %s", rrdFile)
		}
		return rrdUpdater
	}

	u.updatersMu.Lock()
	defer u.updatersMu.Unlock()

	if u.Debug {
		log.Printf("Creating new updater for %s", rrdFile)
	}
	rrdUpdater = rrd.NewUpdater(rrdFile)
	rrdUpdater.SetTemplate("temp_C")
	u.updaters[rrdFile] = rrdUpdater
	return rrdUpdater
}

func (u *Updater) handleMessage(client mqtt.Client, msg mqtt.Message) {
	if u.Debug {
		log.Printf("Received message: %s", string(msg.Payload()))
	}

	var event Event
	if err := json.Unmarshal(msg.Payload(), &event); err != nil {
		log.Printf("Error parsing JSON: %v", err)
		return
	}

	model := u.sanitize(event.Model)
	rrdFileName := fmt.Sprintf("%s-%d-%d.rrd", model, event.ID, event.Channel)
	rrdFile := u.RrdDir + string(os.PathSeparator) + rrdFileName

	rrdUpdater := u.getUpdater(rrdFile)
	if u.Debug {
		log.Printf("Updating RRD file: %s with temperature: %f at time: %s", rrdFile, event.TemperatureC, event.Time)
	}
	if err := rrdUpdater.Update(event.Time.Unix(), event.TemperatureC); err != nil {
		log.Printf("Error updating RRD: %v", err)
	}
}

// Start connects to the MQTT broker and subscribes to rtl_433 events,
// updating RRD files as they arrive.
func (u *Updater) Start() error {
	if u.Debug {
		log.Println("Connecting to MQTT broker...")
	}
	opts := mqtt.NewClientOptions().AddBroker(u.Broker)
	opts.SetClientID("gwether-dev")
	opts.SetUsername(u.Username)
	opts.SetPassword(u.Password)
	u.client = mqtt.NewClient(opts)

	if token := u.client.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}
	if u.Debug {
		log.Println("Connected to MQTT broker.")
	}

	if u.Debug {
		log.Println("Subscribing to topic 'events'...")
	}

	if token := u.client.Subscribe("rtl_433/cubieboard/events", 0, u.handleMessage); token.Wait() && token.Error() != nil {
		u.client.Disconnect(250)
		return fmt.Errorf("failed to subscribe: %w", token.Error())
	}
	if u.Debug {
		log.Println("Subscribed to topic 'events'.")
	}

	return nil
}

// Stop disconnects from the MQTT broker.
func (u *Updater) Stop() {
	if u.client != nil {
		u.client.Disconnect(250)
	}
}
