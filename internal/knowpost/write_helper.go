package knowpost

import "encoding/json"

// --- [纯工具函数] ---

// publicURL 根据 OSS 配置生成对象的公开访问地址。
func (s *KnowPostService) publicURL(objectKey string) string {
	if s.ossCfg.PublicDomain != "" {
		domain := s.ossCfg.PublicDomain
		if domain[len(domain)-1] == '/' {
			domain = domain[:len(domain)-1]
		}
		return domain + "/" + objectKey
	}
	return "https://" + s.ossCfg.Bucket + "." + s.ossCfg.Endpoint + "/" + objectKey
}

// isValidVisible 校验可见性设置是否合法。
func isValidVisible(v KnowPostVisibility) bool {
	switch v {
	case KnowPostVisibilityPublic, KnowPostVisibilityFollowers, KnowPostVisibilitySchool, KnowPostVisibilityPrivate, KnowPostVisibilityUnlisted:
		return true
	}
	return false
}

// toJSON 将任意值序列化为 JSON 字符串。
func toJSON[T any](v T) string {
	b, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	return string(b)
}

// visiblePtr 安全地解引用 *KnowPostVisibility 指针。
// nil 指针返回 KnowPostVisibility 零值（空字符串）。
func visiblePtr(v *KnowPostVisibility) KnowPostVisibility {
	if v == nil {
		return ""
	}
	return *v
}

// strVal 安全地解引用 *string 指针。
func strVal(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
