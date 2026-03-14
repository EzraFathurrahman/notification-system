package notification

import (
	"context"
	"fmt"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/EzraFathurrahman/notification-system/pkg/logger"
	pb "github.com/EzraFathurrahman/notification-system/proto"
)

// GRPCServer implement interface yang di-generate protoc
type GRPCServer struct {
	pb.UnimplementedNotificationServiceServer
	repo Repository
}

func NewGRPCServer(repo Repository) *GRPCServer {
	return &GRPCServer{repo: repo}
}

func (s *GRPCServer) GetLastNotification(ctx context.Context, req *pb.GetLastNotificationRequest) (*pb.GetLastNotificationResponse, error) {
	if req.UserId == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}

	logger.Info(ctx, "grpc: get last notification",
		zap.String("user_id", req.UserId),
	)

	n, err := s.repo.FindLastByUserID(ctx, req.UserId)
	if err != nil {
		logger.Error(ctx, "grpc: failed to find notification",
			zap.String("user_id", req.UserId),
			zap.Error(err),
		)
		return nil, status.Error(codes.Internal, "internal server error")
	}
	if n == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("no notification found for user %s", req.UserId))
	}

	return &pb.GetLastNotificationResponse{
		NotificationId: n.ID,
		OrderId:        n.OrderID,
		Channel:        n.Channel,
		Status:         n.Status,
		CreatedAt:      n.CreatedAt.String(),
	}, nil
}
