package platform

type DeploymentWindow struct {
	ID                                                            string
	Revision, From, Until, Requests, Errors, Joint, GroupRequests int64
}
