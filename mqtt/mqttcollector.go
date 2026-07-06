package mqtt

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"github.com/anbcorp/gwether/rrd"
	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// MqttCollector connects to an MQTT broker, subscribes to rtl_433 events, and
// updates the corresponding RRD files as events arrive.
type MqttCollector struct {
	Broker   string
	Username string
	Password string
	Debug    bool

	rrdUpdater *rrd.RRDUpdater
	client     mqtt.Client
}

func New(broker string, rrdUpdater *rrd.RRDUpdater, username, password string, debug bool) *MqttCollector {
	return &MqttCollector{
		Broker:     broker,
		rrdUpdater: rrdUpdater,
		Username:   username,
		Password:   password,
		Debug:      debug,
	}
}

// var nonASCIIOrUpperRegexp = regexp.MustCompile(`[^a-z0-9]+`)
func (mc *MqttCollector) sanitize(s string) string {
	s = strings.ToLower(s)
	// TODO: Sanitize properly for 'correct' ascii filenames
	// s = nonASCIIOrUpperRegexp.ReplaceAllString(s, "")
	if mc.Debug {
		log.Printf("Sanitized model: %s", s)
	}
	return s
}

func (mc *MqttCollector) handleMessage(client mqtt.Client, msg mqtt.Message) {
	if mc.Debug {
		log.Printf("Received message: %s", string(msg.Payload()))
	}

	var event Event
	if err := json.Unmarshal(msg.Payload(), &event); err != nil {
		log.Printf("Error parsing JSON: %v", err)
		return
	}

	model := mc.sanitize(event.Model)
	rrdFileName := fmt.Sprintf("%s-%d-%d.rrd", model, event.ID, event.Channel)

	rrdUpdater := mc.rrdUpdater.GetUpdater(rrdFileName)
	if mc.Debug {
		log.Printf("Updating RRD file: %s with temperature: %f at time: %s, %v", rrdFileName, event.TemperatureC, event.Time, rrdUpdater)
	}
	if err := rrdUpdater.Update(event.Time.Unix(), event.TemperatureC); err != nil {
		log.Printf("Error updating RRD: %v", err)
	}
}

// Start connects to the MQTT broker and subscribes to rtl_433 events,
// updating RRD files as they arrive.
func (mc *MqttCollector) Start() error {
	if mc.Debug {
		log.Println("Connecting to MQTT broker...")
	}
	opts := mqtt.NewClientOptions().AddBroker(mc.Broker)
	opts.SetClientID("gwether-dev")
	opts.SetUsername(mc.Username)
	opts.SetPassword(mc.Password)
	mc.client = mqtt.NewClient(opts)

	if token := mc.client.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("failed to connect to MQTT broker: %w", token.Error())
	}
	if mc.Debug {
		log.Println("Connected to MQTT broker.")
	}

	if mc.Debug {
		log.Println("Subscribing to topic 'events'...")
	}

	if token := mc.client.Subscribe("rtl_433/cubieboard/events", 0, mc.handleMessage); token.Wait() && token.Error() != nil {
		mc.client.Disconnect(250)
		return fmt.Errorf("failed to subscribe: %w", token.Error())
	}
	if mc.Debug {
		log.Println("Subscribed to topic 'events'.")
	}

	return nil
}

// Stop disconnects from the MQTT broker.
func (mc *MqttCollector) Stop() {
	if mc.client != nil {
		mc.client.Disconnect(250)
	}
}
