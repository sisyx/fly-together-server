package services

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

func readEvent(t *testing.T, conn *websocket.Conn, wanted string) Message {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		var msg Message
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatal(err)
		}
		if msg.Event == wanted {
			return msg
		}
	}
}

func makeVoiceOffer(t *testing.T) (*webrtc.PeerConnection, webrtc.SessionDescription) {
	t.Helper()
	pc, err := webrtc.NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pc.AddTransceiverFromKind(webrtc.RTPCodecTypeAudio); err != nil {
		pc.Close()
		t.Fatal(err)
	}
	offer, err := pc.CreateOffer(nil)
	if err != nil {
		pc.Close()
		t.Fatal(err)
	}
	gathered := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(offer); err != nil {
		pc.Close()
		t.Fatal(err)
	}
	<-gathered
	return pc, *pc.LocalDescription()
}

func TestVoiceSignalingAndLeave(t *testing.T) {
	a, err := NewApp(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(a.Handler())
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.WriteJSON(message("voice-hello", nil)); err != nil {
		t.Fatal(err)
	}
	readEvent(t, conn, "voice-ready")
	if err := conn.WriteJSON(message("offer", map[string]any{})); err != nil {
		t.Fatal(err)
	}
	readEvent(t, conn, "voice-error")

	pc, offer := makeVoiceOffer(t)
	defer pc.Close()
	if err := conn.WriteJSON(message("offer", map[string]any{"sdp": offer})); err != nil {
		t.Fatal(err)
	}
	answerMessage := readEvent(t, conn, "answer")
	var answer struct {
		SDP webrtc.SessionDescription `json:"sdp"`
	}
	if err := json.Unmarshal(answerMessage.Data, &answer); err != nil {
		t.Fatal(err)
	}
	if answer.SDP.Type != webrtc.SDPTypeAnswer || answer.SDP.SDP == "" {
		t.Fatalf("invalid answer: %+v", answer.SDP)
	}
	if err := pc.SetRemoteDescription(answer.SDP); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(message("voice-leave", nil)); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(message("voice-hello", nil)); err != nil {
		t.Fatal(err)
	}
	readEvent(t, conn, "voice-ready")
	a.mu.Lock()
	remaining := len(a.members["voice-chat"])
	a.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("voice peer leaked after leave: %d", remaining)
	}
}

func TestVoiceRoomCapacityAndDisconnect(t *testing.T) {
	a, err := NewApp(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(a.Handler())
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	connections := make([]*websocket.Conn, 3)
	peers := make([]*webrtc.PeerConnection, 3)
	for i := range connections {
		connections[i], _, err = websocket.DefaultDialer.Dial(url, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer connections[i].Close()
		if err := connections[i].WriteJSON(message("voice-hello", nil)); err != nil {
			t.Fatal(err)
		}
		readEvent(t, connections[i], "voice-ready")
		peers[i], _ = makeVoiceOffer(t)
		defer peers[i].Close()
	}

	for i := 0; i < 2; i++ {
		if err := connections[i].WriteJSON(message("offer", map[string]any{"sdp": *peers[i].LocalDescription()})); err != nil {
			t.Fatal(err)
		}
		readEvent(t, connections[i], "answer")
	}
	if err := connections[2].WriteJSON(message("offer", map[string]any{"sdp": *peers[2].LocalDescription()})); err != nil {
		t.Fatal(err)
	}
	readEvent(t, connections[2], "voice-error")
	connections[0].Close()

	deadline := time.Now().Add(3 * time.Second)
	for {
		a.mu.Lock()
		count := len(a.members["voice-chat"])
		a.mu.Unlock()
		if count == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("disconnect did not release room slot: %d", count)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := connections[2].WriteJSON(message("offer", map[string]any{"sdp": *peers[2].LocalDescription()})); err != nil {
		t.Fatal(err)
	}
	readEvent(t, connections[2], "answer")
}
