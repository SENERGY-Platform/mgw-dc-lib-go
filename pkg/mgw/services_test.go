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
	"context"
	"sync"
	"testing"
	"time"
)

type testDevice struct{ id string }

func (d testDevice) GetInfo() DeviceInfo {
	return DeviceInfo{Id: d.id, State: Online}
}

func TestRegisterSeveralServices(t *testing.T) {
	client := &Client[testDevice]{ctx: context.Background(), devices: map[string]testDevice{}}
	done := make(chan struct{})
	go func() {
		f := func(testDevice, interface{}) (interface{}, error) { return nil, nil }
		client.RegisterService("a", f, nil)
		client.RegisterService("b", f, nil)
		client.RegisterService("c", f, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("second RegisterService blocks")
	}
	if len(client.services) != 3 {
		t.Errorf("got %d services", len(client.services))
	}
}

func TestGetDevicesWhileDevicesChange(t *testing.T) {
	client := &Client[testDevice]{ctx: context.Background(), devices: map[string]testDevice{}}
	wg := sync.WaitGroup{}
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			client.devicesMux.Lock()
			client.devices["d"] = testDevice{id: "d"}
			delete(client.devices, "d")
			client.devicesMux.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			for range client.GetDevices() {
			}
		}
	}()
	wg.Wait()
}
