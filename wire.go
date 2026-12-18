package main

// Wire response types. The bridge speaks JSON over stdio; these
// structs are the typed Go-side mirror of every op's "result". Python
// validates the JSON into Pydantic; this side gets compile-time
// safety on the producing path.

type sendResp struct {
	MessageID string `json:"message_id"`
	TS        int64  `json:"ts"`
}

type stateResp struct {
	Connected bool   `json:"connected"`
	LoggedIn  bool   `json:"logged_in"`
	JID       string `json:"jid"`
	SelfLID   string `json:"self_lid"`
	PushName  string `json:"push_name"`
	Platform  string `json:"platform"`
}

type contactRow struct {
	LID          string `json:"lid"`
	Phone        string `json:"phone"`
	JID          string `json:"jid"`
	PushName     string `json:"push_name"`
	FullName     string `json:"full_name"`
	FirstName    string `json:"first_name"`
	BusinessName string `json:"business_name"`
}

type contactsResp struct {
	Contacts []contactRow `json:"contacts"`
}

type chatRowResp struct {
	JID           string `json:"jid"`
	Name          string `json:"name"`
	IsGroup       bool   `json:"is_group"`
	LastMessageTS int64  `json:"last_message_ts"`
}

type chatsResp struct {
	Chats []chatRowResp `json:"chats"`
}

type messageRow struct {
	ID        string `json:"id"`
	ChatJID   string `json:"chat_jid"`
	SenderJID string `json:"sender_jid"`
	FromMe    bool   `json:"from_me"`
	TS        int64  `json:"ts"`
	Text      string `json:"text"`
	MediaType string `json:"media_type"`
}

type messagesResp struct {
	Messages []messageRow `json:"messages"`
}

type downloadResp struct {
	Path      string `json:"path,omitempty"`
	Base64    string `json:"base64,omitempty"`
	Size      int    `json:"size"`
	MediaType string `json:"media_type"`
}

type groupMember struct {
	JID          string `json:"jid"`
	LID          string `json:"lid"`
	Phone        string `json:"phone"`
	IsAdmin      bool   `json:"is_admin"`
	IsSuperAdmin bool   `json:"is_super_admin"`
	DisplayName  string `json:"display_name"`
}

type groupMembersResp struct {
	Members []groupMember `json:"members"`
}

type groupInfoResult struct {
	JID     string        `json:"jid"`
	Name    string        `json:"name"`
	Topic   string        `json:"topic"`
	Owner   string        `json:"owner"`
	Members []groupMember `json:"members"`
}

type inviteLinkResp struct {
	URL string `json:"url"`
}

type profileResp struct {
	LID         string `json:"lid"`
	DisplayName string `json:"display_name"`
	Status      string `json:"status"`
	PictureURL  string `json:"picture_url"`
	PictureID   string `json:"picture_id"`
}
