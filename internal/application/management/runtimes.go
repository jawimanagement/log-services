package management

// RuntimeGroup requires each enabled independent runtime to initialize before reporting overall availability.
type RuntimeGroup []DeliveryRuntime

// Health preserves the first unavailable runtime's safe diagnostic without coupling their worker loops.
func (r RuntimeGroup) Health() (bool, string) {
	for _, runtime := range r {
		if ready, issue := runtime.Health(); !ready {
			return false, issue
		}
	}
	return true, ""
}
