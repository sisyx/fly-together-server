package services

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dhowden/tag"
	"github.com/gorilla/websocket"
	"github.com/pion/webrtc/v4"
)

type Metadata struct {
	Title    string `json:"title"`
	Artist   string `json:"artist,omitempty"`
	Album    string `json:"album,omitempty"`
	Year     string `json:"year,omitempty"`
	CoverURL string `json:"coverUrl,omitempty"`
}
type Track struct {
	Filename     string   `json:"filename"`
	OriginalName string   `json:"originalName"`
	URL          string   `json:"url"`
	Metadata     Metadata `json:"metadata"`
}
type SavedTrack struct {
	ID           string   `json:"id"`
	Filename     string   `json:"filename"`
	OriginalName string   `json:"originalName"`
	URL          string   `json:"url"`
	SavedAt      string   `json:"savedAt"`
	Metadata     Metadata `json:"metadata"`
	Likes        []string `json:"likes,omitempty"`
}
type State struct {
	Track       *Track  `json:"track"`
	Playing     bool    `json:"playing"`
	CurrentTime float64 `json:"currentTime"`
	Duration    float64 `json:"duration"`
}
type Message struct {
	Event string          `json:"event"`
	Data  json.RawMessage `json:"data,omitempty"`
}
type client struct {
	id   string
	conn *websocket.Conn
	name string
	send chan Message
	peer *Peer
}

type app struct {
	mu        sync.Mutex
	dataDir   string
	savedFile string
	state     State
	clients   map[*client]bool
	host      *client
	upgrader  websocket.Upgrader
	members   map[string]map[*Peer]struct{}
}

func NewApp(dataDir string) (*app, error) {
	for _, dir := range []string{"uploads", "covers"} {
		if err := os.MkdirAll(filepath.Join(dataDir, dir), 0755); err != nil {
			return nil, err
		}
	}
	return &app{dataDir: dataDir, savedFile: filepath.Join(dataDir, "saved-tracks.json"), clients: make(map[*client]bool), members: make(map[string]map[*Peer]struct{}), upgrader: websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}}, nil
}
func (a *app) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/state", a.getState)
	mux.HandleFunc("GET /api/saved", a.getSaved)
	mux.HandleFunc("POST /api/saved/{id}/like", a.likeSaved)
	mux.HandleFunc("DELETE /api/saved/{id}", a.deleteSaved)
	mux.HandleFunc("POST /api/saved/{id}/set-current", a.setCurrent)
	mux.HandleFunc("GET /api/saved/{id}/download", a.download)
	mux.HandleFunc("GET /api/metadata/{filename}", a.getMetadata)
	mux.HandleFunc("POST /upload", a.upload)
	mux.HandleFunc("GET /ws", a.websocket)
	mux.Handle("GET /uploads/", http.StripPrefix("/uploads/", http.FileServer(http.Dir(filepath.Join(a.dataDir, "uploads")))))
	mux.Handle("GET /covers/", http.StripPrefix("/covers/", http.FileServer(http.Dir(filepath.Join(a.dataDir, "covers")))))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		mux.ServeHTTP(w, r)
	})
}
func jsonResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func fail(w http.ResponseWriter, status int, message string) {
	jsonResponse(w, status, map[string]string{"error": message})
}
func (a *app) readSaved() []SavedTrack {
	bytes, err := os.ReadFile(a.savedFile)
	if err != nil {
		return []SavedTrack{}
	}
	var tracks []SavedTrack
	if json.Unmarshal(bytes, &tracks) != nil || tracks == nil {
		return []SavedTrack{}
	}
	return tracks
}
func (a *app) writeSaved(tracks []SavedTrack) error {
	bytes, err := json.MarshalIndent(tracks, "", "  ")
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(a.dataDir, ".saved-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(bytes); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	return os.Rename(temp.Name(), a.savedFile)
}
func randomID() string { var b [12]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) }
func (a *app) addSaved(track Track) error {
	tracks := a.readSaved()
	for _, t := range tracks {
		if t.Filename == track.Filename {
			return nil
		}
	}
	tracks = append(tracks, SavedTrack{ID: randomID(), Filename: track.Filename, OriginalName: track.OriginalName, URL: track.URL, SavedAt: time.Now().UTC().Format(time.RFC3339), Metadata: track.Metadata})
	return a.writeSaved(tracks)
}
func (a *app) getState(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	jsonResponse(w, 200, a.state)
}
func (a *app) getSaved(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	jsonResponse(w, 200, map[string]any{"saved": a.readSaved()})
}
func (a *app) findSaved(id string) (SavedTrack, bool) {
	for _, t := range a.readSaved() {
		if t.ID == id {
			return t, true
		}
	}
	return SavedTrack{}, false
}
func (a *app) likeSaved(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body) != nil {
		fail(w, 400, "A valid listener name is required")
		return
	}
	name := strings.Join(strings.Fields(body.Name), " ")
	if len([]rune(name)) > 40 {
		name = string([]rune(name)[:40])
	}
	if len([]rune(name)) < 2 {
		fail(w, 400, "A valid listener name is required")
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	tracks := a.readSaved()
	for i := range tracks {
		if tracks[i].ID == r.PathValue("id") {
			liked := true
			for j, existing := range tracks[i].Likes {
				if strings.EqualFold(existing, name) {
					tracks[i].Likes = append(tracks[i].Likes[:j], tracks[i].Likes[j+1:]...)
					liked = false
					break
				}
			}
			if liked {
				tracks[i].Likes = append(tracks[i].Likes, name)
			}
			if err := a.writeSaved(tracks); err != nil {
				fail(w, 500, err.Error())
				return
			}
			likes := tracks[i].Likes
			if likes == nil {
				likes = []string{}
			}
			a.broadcast("track-liked", map[string]any{"trackId": tracks[i].ID, "likes": likes}, nil)
			jsonResponse(w, 200, map[string]any{"liked": liked, "likeCount": len(likes), "likes": likes})
			return
		}
	}
	fail(w, 404, "Saved track not found")
}
func (a *app) deleteSaved(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	tracks := a.readSaved()
	for i, t := range tracks {
		if t.ID == r.PathValue("id") {
			tracks = append(tracks[:i], tracks[i+1:]...)
			if err := a.writeSaved(tracks); err != nil {
				fail(w, 500, err.Error())
				return
			}
			w.WriteHeader(204)
			return
		}
	}
	fail(w, 404, "Saved track not found")
}
func safeFilename(name string) bool {
	return name != "" && name == filepath.Base(name) && name != "." && name != ".." && !strings.ContainsAny(name, "/\\")
}
func (a *app) audioPath(filename string) (string, error) {
	if !safeFilename(filename) {
		return "", errors.New("invalid filename")
	}
	return filepath.Join(a.dataDir, "uploads", filename), nil
}
func (a *app) setCurrent(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.findSaved(r.PathValue("id"))
	if !ok {
		fail(w, 404, "Saved track not found")
		return
	}
	path, err := a.audioPath(entry.Filename)
	if err != nil {
		fail(w, 404, "Audio file no longer available")
		return
	}
	if _, err = os.Stat(path); err != nil {
		fail(w, 404, "Audio file no longer available")
		return
	}
	metadata := entry.Metadata
	if metadata.Title == "" {
		metadata = a.extractMetadata(path, entry.OriginalName)
	}
	track := Track{Filename: entry.Filename, OriginalName: entry.OriginalName, URL: "/uploads/" + entry.Filename, Metadata: metadata}
	a.selectTrack(track)
	jsonResponse(w, 200, track)
}
func (a *app) selectTrack(track Track) {
	a.state = State{Track: &track}
	a.broadcast("track-changed", track, nil)
}
func (a *app) download(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	entry, ok := a.findSaved(r.PathValue("id"))
	a.mu.Unlock()
	if !ok {
		fail(w, 404, "Saved track not found")
		return
	}
	path, err := a.audioPath(entry.Filename)
	if err != nil {
		fail(w, 404, "Audio file no longer available")
		return
	}
	if _, err = os.Stat(path); err != nil {
		fail(w, 404, "Audio file no longer available")
		return
	}
	name := strings.Map(func(ch rune) rune {
		if ch == '"' || ch == '\\' || ch == '\r' || ch == '\n' {
			return '_'
		}
		return ch
	}, entry.OriginalName)
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	http.ServeFile(w, r, path)
}
func (a *app) getMetadata(w http.ResponseWriter, r *http.Request) {
	filename := r.PathValue("filename")
	path, err := a.audioPath(filename)
	if err != nil {
		fail(w, 404, "File not found")
		return
	}
	if _, err = os.Stat(path); err != nil {
		fail(w, 404, "File not found")
		return
	}
	a.mu.Lock()
	name := filename
	for _, t := range a.readSaved() {
		if t.Filename == filename {
			name = t.OriginalName
			break
		}
	}
	a.mu.Unlock()
	jsonResponse(w, 200, map[string]any{"filename": filename, "metadata": a.extractMetadata(path, name)})
}
func (a *app) extractMetadata(path, name string) Metadata {
	ext := filepath.Ext(name)
	meta := Metadata{Title: strings.TrimSuffix(filepath.Base(name), ext)}
	if strings.ToLower(filepath.Ext(path)) != ".mp3" {
		return meta
	}
	file, err := os.Open(path)
	if err != nil {
		return meta
	}
	defer file.Close()
	tags, err := tag.ReadFrom(file)
	if err != nil {
		return meta
	}
	if tags.Title() != "" {
		meta.Title = tags.Title()
	}
	meta.Artist = tags.Artist()
	meta.Album = tags.Album()
	if tags.Year() != 0 {
		meta.Year = strconv.Itoa(tags.Year())
	}
	if picture := tags.Picture(); picture != nil && len(picture.Data) > 0 {
		ext := "." + strings.TrimPrefix(strings.ToLower(picture.Ext), ".")
		if ext != ".png" && ext != ".gif" && ext != ".webp" {
			ext = ".jpg"
		}
		coverName := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)) + ext
		coverPath := filepath.Join(a.dataDir, "covers", coverName)
		if _, err := os.Stat(coverPath); os.IsNotExist(err) {
			_ = os.WriteFile(coverPath, picture.Data, 0644)
		}
		meta.CoverURL = "/covers/" + coverName
	}
	return meta
}
func (a *app) upload(w http.ResponseWriter, r *http.Request) {
	const maxSize = 50 << 20
	r.Body = http.MaxBytesReader(w, r.Body, maxSize+(1<<20))
	if err := r.ParseMultipartForm(maxSize); err != nil {
		fail(w, 400, "Upload exceeds 50MB or is invalid")
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}
	file, header, err := r.FormFile("audio")
	if err != nil {
		fail(w, 400, "No file uploaded")
		return
	}
	defer file.Close()
	name := filepath.Base(header.Filename)
	ext := strings.ToLower(filepath.Ext(name))
	if ext != ".mp3" && ext != ".wav" && ext != ".ogg" && ext != ".m4a" {
		fail(w, 400, "Only mp3, wav, ogg, m4a are allowed")
		return
	}
	filename := "track_" + randomID() + ext
	path := filepath.Join(a.dataDir, "uploads", filename)
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		fail(w, 500, err.Error())
		return
	}
	n, err := io.Copy(out, io.LimitReader(file, maxSize+1))
	closeErr := out.Close()
	if err != nil || closeErr != nil || n > maxSize {
		os.Remove(path)
		fail(w, 400, "Upload exceeds 50MB or is invalid")
		return
	}
	track := Track{Filename: filename, OriginalName: name, URL: "/uploads/" + filename, Metadata: a.extractMetadata(path, name)}
	a.mu.Lock()
	err = a.addSaved(track)
	if err == nil {
		a.selectTrack(track)
	}
	a.mu.Unlock()
	if err != nil {
		os.Remove(path)
		fail(w, 500, err.Error())
		return
	}
	jsonResponse(w, 200, map[string]any{"url": track.URL, "originalName": track.OriginalName, "metadata": track.Metadata})
}
func message(event string, data any) Message {
	bytes, _ := json.Marshal(data)
	return Message{Event: event, Data: bytes}
}
func (a *app) send(c *client, event string, data any) {
	select {
	case c.send <- message(event, data):
	default:
	}
}

// broadcast is called while a.mu is held.
func (a *app) broadcast(event string, data any, except *client) {
	for c := range a.clients {
		if c != except {
			a.send(c, event, data)
		}
	}
}
func (a *app) roles() {
	for c := range a.clients {
		hostID := ""
		if a.host != nil {
			hostID = a.host.id
		}
		a.send(c, "role", map[string]any{"isHost": c == a.host, "hostId": hostID})
	}
}
func (a *app) websocket(w http.ResponseWriter, r *http.Request) {
	conn, err := a.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &client{id: randomID(), conn: conn, send: make(chan Message, 32)}
	a.mu.Lock()
	a.clients[c] = true
	if a.host == nil {
		a.host = c
	}
	a.send(c, "state-sync", a.state)
	a.roles()
	a.broadcast("users-count", len(a.clients), nil)
	a.mu.Unlock()
	go func() {
		for msg := range c.send {
			if err := c.conn.WriteJSON(msg); err != nil {
				return
			}
		}
	}()
	defer func() {
		a.leaveVoice(c)
		a.mu.Lock()
		delete(a.clients, c)
		if a.host == c {
			a.host = nil
			for next := range a.clients {
				a.host = next
				break
			}
		}
		a.roles()
		a.broadcast("users-count", len(a.clients), nil)
		a.mu.Unlock()
		close(c.send)
		conn.Close()
	}()
	for {
		var msg Message
		if err := conn.ReadJSON(&msg); err != nil {
			return
		}
		a.handleMessage(c, msg)
	}
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 }
func (a *app) handleMessage(c *client, msg Message) {
	switch msg.Event {
	case "voice-hello":
		a.send(c, "voice-ready", nil)
		return
	case "offer":
		a.handleVoiceOffer(c, msg.Data)
		return
	case "voice-leave":
		a.leaveVoice(c)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	switch msg.Event {
	case "play":
		a.state.Playing = true
		a.broadcast("play", map[string]any{"currentTime": a.state.CurrentTime}, c)
	case "pause":
		a.state.Playing = false
		a.broadcast("pause", map[string]any{"currentTime": a.state.CurrentTime}, c)
	case "seek":
		var t float64
		if json.Unmarshal(msg.Data, &t) == nil && finite(t) {
			a.state.CurrentTime = t
			a.broadcast("seek", t, c)
		}
	case "position":
		if c != a.host {
			return
		}
		var p struct {
			CurrentTime float64 `json:"currentTime"`
			Duration    float64 `json:"duration"`
		}
		if json.Unmarshal(msg.Data, &p) == nil {
			if finite(p.CurrentTime) {
				a.state.CurrentTime = p.CurrentTime
			}
			if finite(p.Duration) {
				a.state.Duration = p.Duration
			}
			a.broadcast("position-sync", map[string]float64{"currentTime": a.state.CurrentTime, "duration": a.state.Duration}, c)
		}
	case "text-message":
		var message string
		err := json.Unmarshal(msg.Data, &message)
		if err == nil {
			payload := TextMessage{
				SenderName: c.id,
				Message:    message,
			}
			dataBytes, err := json.Marshal(payload)
			if err == nil {
				var data TextMessage
				err = json.Unmarshal(dataBytes, &data)
				if err == nil {
					fmt.Println(data)
					a.broadcast("text-message", data, nil)
				} else {
					fmt.Println(err)
				}
			} else {
				fmt.Println(err)
			}
		}
	}

}

func (a *app) handleVoiceOffer(c *client, data json.RawMessage) {
	var offer struct {
		SDP *webrtc.SessionDescription `json:"sdp"`
	}
	if json.Unmarshal(data, &offer) != nil || offer.SDP == nil || offer.SDP.Type != webrtc.SDPTypeOffer || offer.SDP.SDP == "" {
		a.send(c, "voice-error", map[string]string{"error": "Offer is missing valid SDP"})
		return
	}
	a.leaveVoice(c)
	peer, err := a.newPeer(c)
	if err != nil {
		a.send(c, "voice-error", map[string]string{"error": err.Error()})
		return
	}
	answer, err := peer.answer(*offer.SDP)
	if err != nil {
		log.Printf("answer room=%q: %v", peer.roomID, err)
		peer.close()
		a.send(c, "voice-error", map[string]string{"error": "Could not negotiate WebRTC connection: " + err.Error()})
		return
	}
	a.send(c, "answer", map[string]any{"sdp": answer})
}

func (a *app) leaveVoice(c *client) {
	a.mu.Lock()
	peer := c.peer
	a.mu.Unlock()
	if peer != nil {
		peer.close()
	}
}

func (a *app) newPeer(c *client) (*Peer, error) {
	outTrack, err := webrtc.NewTrackLocalStaticRTP(
		webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1",
		},
		"audio",
		"voice-chat",
	)
	if err != nil {
		return nil, fmt.Errorf("create outgoing audio track: %w", err)
	}

	peer := &Peer{
		app:      a,
		roomID:   "voice-chat",
		owner:    c,
		outTrack: outTrack,
	}

	config := webrtc.Configuration{
		ICEServers: []webrtc.ICEServer{
			{URLs: []string{"stun:stun.l.google.com:19302"}},
		},
	}
	if turnURL := os.Getenv("TURN_URL"); turnURL != "" {
		config.ICEServers = append(config.ICEServers, webrtc.ICEServer{
			URLs:       []string{turnURL},
			Username:   os.Getenv("TURN_USERNAME"),
			Credential: os.Getenv("TURN_CREDENTIAL"),
		})
	}

	pc, err := webrtc.NewPeerConnection(config)
	if err != nil {
		return nil, fmt.Errorf("create peer connection: %w", err)
	}
	peer.pc = pc

	sender, err := pc.AddTrack(outTrack)
	if err != nil {
		_ = pc.Close()
		return nil, fmt.Errorf("add outgoing audio track: %w", err)
	}

	go func() {
		for {
			if _, _, err := sender.ReadRTCP(); err != nil {
				return
			}
		}
	}()

	pc.OnTrack(func(remote *webrtc.TrackRemote, _ *webrtc.RTPReceiver) {
		if remote.Kind() != webrtc.RTPCodecTypeAudio {
			return
		}
		log.Printf("audio track received: room=%q codec=%s", "voice-chat", remote.Codec().MimeType)

		// This is the SFU forwarding loop: read RTP from this participant
		// and write the same RTP packets to the other participant's track.
		for {
			packet, _, err := remote.ReadRTP()
			if err != nil {
				log.Printf("track read ended room=%q: %v", "voice-chat", err)
				return
			}
			if destination := a.otherPeer(peer); destination != nil {
				// The destination track may not be bound yet if the other
				// participant has not completed negotiation. Dropping those
				// early packets is harmless.
				_ = destination.outTrack.WriteRTP(packet)
			}
		}
	})

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		log.Printf("peer connection room=%q state=%s", "voice-chat", state)
		if state == webrtc.PeerConnectionStateFailed {
			// Close asynchronously: PeerConnection.Close may itself trigger
			// another state callback.
			go peer.close()
		}
	})

	if err := a.addPeer(peer); err != nil {
		_ = pc.Close()
		return nil, err
	}
	return peer, nil
}

type TextMessage struct {
	SenderName string `json:"senderName"`
	Message    string `json:"message"`
}

type Peer struct {
	app      *app
	roomID   string
	owner    *client
	pc       *webrtc.PeerConnection
	outTrack *webrtc.TrackLocalStaticRTP
	closeOne sync.Once
}

func (a *app) addPeer(peer *Peer) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	members := a.members[peer.roomID]
	if members == nil {
		members = make(map[*Peer]struct{})
		a.members[peer.roomID] = members
	}
	if len(members) >= 2 {
		return errors.New("this room already has two participants")
	}
	members[peer] = struct{}{}
	peer.owner.peer = peer
	return nil
}

func (a *app) removePeer(peer *Peer) {
	a.mu.Lock()
	defer a.mu.Unlock()

	members := a.members[peer.roomID]
	delete(members, peer)
	if peer.owner.peer == peer {
		peer.owner.peer = nil
	}
	if len(members) == 0 {
		delete(a.members, peer.roomID)
	}
}

func (p *Peer) close() {
	p.closeOne.Do(func() {
		p.app.removePeer(p)
		if p.pc != nil {
			_ = p.pc.Close()
		}
		log.Printf("peer left room=%q", p.roomID)
	})
}

func (p *Peer) answer(offer webrtc.SessionDescription) (*webrtc.SessionDescription, error) {
	if err := p.pc.SetRemoteDescription(offer); err != nil {
		return nil, fmt.Errorf("set remote description: %w", err)
	}

	answer, err := p.pc.CreateAnswer(nil)
	if err != nil {
		return nil, fmt.Errorf("create answer: %w", err)
	}

	gatherComplete := webrtc.GatheringCompletePromise(p.pc)
	if err := p.pc.SetLocalDescription(answer); err != nil {
		return nil, fmt.Errorf("set local description: %w", err)
	}
	<-gatherComplete

	local := p.pc.LocalDescription()
	if local == nil {
		return nil, errors.New("local description is nil after ICE gathering")
	}
	return local, nil
}

func (a *app) otherPeer(peer *Peer) *Peer {
	a.mu.Lock()
	defer a.mu.Unlock()

	for candidate := range a.members[peer.roomID] {
		if candidate != peer {
			return candidate
		}
	}
	return nil
}
