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
	"fmt"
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

func TestScheduledServiceSkipsEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// No MQTT client: sending an event or a device error would panic on the
	// nil client, so reaching the second call proves the first sent nothing.
	client := &Client[testDevice]{ctx: ctx, devices: map[string]testDevice{"d": {id: "d"}}}
	calls := make(chan struct{}, 2)
	f := func(testDevice, interface{}) (interface{}, error) {
		calls <- struct{}{}
		return nil, fmt.Errorf("read failed: %w", ErrSkipEvent)
	}
	d := 10 * time.Millisecond
	client.RegisterService("a", f, &d)
	for i := 0; i < 2; i++ {
		select {
		case <-calls:
		case <-time.After(time.Second):
			t.Fatalf("service called %d times, want 2", i)
		}
	}
}
