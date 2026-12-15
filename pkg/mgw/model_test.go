/*
 * Copyright (c) 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package mgw

import (
	"encoding/json"
	"testing"
)

func TestDeviceInfoUpdateWithoutAttributesKeepsJson(t *testing.T) {
	update := DeviceInfoUpdate{
		Method:   "set",
		DeviceId: "x2gHd2fwdxjUR_lmee3bLw-5ecf7fb0bf6d",
		Data: DeviceInfo{
			Id:         "x2gHd2fwdxjUR_lmee3bLw-5ecf7fb0bf6d",
			Name:       "airSensor",
			State:      Online,
			DeviceType: "urn:infai:ses:device-type:a8cbd322-9d8c-4f4c-afec-ae4b7986b6ed",
		},
	}
	msg, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	expected := `{"method":"set","device_id":"x2gHd2fwdxjUR_lmee3bLw-5ecf7fb0bf6d","data":{"name":"airSensor","state":"online","device_type":"urn:infai:ses:device-type:a8cbd322-9d8c-4f4c-afec-ae4b7986b6ed"}}`
	if string(msg) != expected {
		t.Errorf("got  %s\nwant %s", msg, expected)
	}
}

func TestDeviceInfoUpdateWithEmptyAttributesOmitsKey(t *testing.T) {
	update := DeviceInfoUpdate{
		Method:   "set",
		DeviceId: "dev",
		Data: DeviceInfo{
			Name:       "airSensor",
			State:      Online,
			DeviceType: "type",
			Attributes: []Attribute{},
		},
	}
	msg, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	expected := `{"method":"set","device_id":"dev","data":{"name":"airSensor","state":"online","device_type":"type"}}`
	if string(msg) != expected {
		t.Errorf("got  %s\nwant %s", msg, expected)
	}
}

func TestDeviceInfoUpdateWithAttributes(t *testing.T) {
	update := DeviceInfoUpdate{
		Method:   "set",
		DeviceId: "dev",
		Data: DeviceInfo{
			Name:       "airSensor",
			State:      Online,
			DeviceType: "type",
			Attributes: []Attribute{
				{Key: "vendor", Value: "acme"},
				{Key: "firmware", Value: "1.2.3"},
			},
		},
	}
	msg, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	expected := `{"method":"set","device_id":"dev","data":{"name":"airSensor","state":"online","device_type":"type","attributes":[{"key":"vendor","value":"acme"},{"key":"firmware","value":"1.2.3"}]}}`
	if string(msg) != expected {
		t.Errorf("got  %s\nwant %s", msg, expected)
	}
}
