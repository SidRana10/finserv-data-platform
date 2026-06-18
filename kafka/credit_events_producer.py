#!/usr/bin/env python3
"""
Kafka Producer for Real-time Credit Events
Most popular streaming pattern for financial data pipelines
"""

import json
import time
import uuid
from datetime import datetime
from typing import Dict, Any
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class CreditEventsProducer:
    """
    Kafka producer for real-time credit assessment events
    Most common pattern for streaming financial data
    """
    
    def __init__(self, bootstrap_servers='localhost:9092'):
        """Initialize Kafka producer with financial services configuration"""
        
        # Most common Kafka configuration for financial services
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
            key_serializer=lambda k: str(k).encode('utf-8'),
            
            # Reliability settings (critical for financial data)
            acks='all',  # Wait for all replicas to acknowledge
            retries=5,   # Retry failed sends
            max_in_flight_requests_per_connection=1,  # Ensure ordering
            
            # Performance settings
            batch_size=16384,
            linger_ms=10,
            compression_type='snappy',
            
            # Security settings (common in financial institutions)
            security_protocol='SASL_SSL',  # Would be configured in production
            sasl_mechanism='PLAIN',
            
            # Idempotence (prevent duplicate messages)
            enable_idempotence=True
        )
        
        # Topic configuration (most common financial data topics)
        self.topics = {
            'credit-applications': 'credit.applications.v1',
            'credit-decisions': 'credit.decisions.v1', 
            'risk-scores': 'risk.scores.v1',
            'fraud-alerts': 'fraud.alerts.v1',
            'gdpr-events': 'gdpr.events.v1',
            'audit-trail': 'audit.trail.v1'
        }
    
    def send_credit_application_event(self, customer_id: str, application_data: Dict[str, Any]):
        """
        Send credit application event
        Most common real-time event in financial services
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': 'credit_application_submitted',
            'timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'application_id': f"APP_{int(time.time())}",
            'data': {
                'requested_amount': application_data.get('amount', 0),
                'loan_type': application_data.get('loan_type', 'personal'),
                'term_months': application_data.get('term_months', 12),
                'annual_income': application_data.get('annual_income', 0),
                'employment_status': application_data.get('employment_status', 'employed'),
                'housing_status': application_data.get('housing_status', 'rent'),
                'application_channel': application_data.get('channel', 'web')
            },
            'metadata': {
                'source_system': 'loan_origination',
                'version': '1.0',
                'region': application_data.get('region', 'US'),
                'gdpr_applicable': application_data.get('region') in ['EU', 'UK']
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['credit-applications'],
                key=customer_id,
                value=event
            )
            
            # Wait for send to complete (synchronous for demo)
            record_metadata = future.get(timeout=10)
            
            logger.info(f"Credit application event sent: {event['event_id']}")
            logger.info(f"Topic: {record_metadata.topic}, Partition: {record_metadata.partition}")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send credit application event: {e}")
            raise
    
    def send_credit_decision_event(self, customer_id: str, application_id: str, decision_data: Dict[str, Any]):
        """
        Send credit decision event
        Critical real-time event for instant decisions
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': 'credit_decision_made',
            'timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'application_id': application_id,
            'data': {
                'decision': decision_data.get('decision', 'pending'),  # approved, declined, pending
                'decision_reason': decision_data.get('reason', 'automated_scoring'),
                'approved_amount': decision_data.get('approved_amount', 0),
                'interest_rate': decision_data.get('interest_rate', 0.0),
                'credit_score': decision_data.get('credit_score', 0),
                'risk_tier': decision_data.get('risk_tier', 'medium'),
                'decision_time_ms': decision_data.get('processing_time_ms', 0),
                'model_version': decision_data.get('model_version', 'v2.1')
            },
            'metadata': {
                'source_system': 'credit_decisioning',
                'version': '1.0',
                'requires_manual_review': decision_data.get('manual_review', False),
                'compliance_flags': decision_data.get('compliance_flags', [])
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['credit-decisions'],
                key=customer_id,
                value=event
            )
            
            record_metadata = future.get(timeout=10)
            logger.info(f"Credit decision event sent: {event['event_id']}")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send credit decision event: {e}")
            raise
    
    def send_risk_score_update_event(self, customer_id: str, score_data: Dict[str, Any]):
        """
        Send risk score update event
        Common pattern for real-time risk monitoring
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': 'risk_score_updated',
            'timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'data': {
                'current_score': score_data.get('score', 0.5),
                'previous_score': score_data.get('previous_score', 0.5),
                'score_change': score_data.get('score_change', 0.0),
                'risk_factors': score_data.get('risk_factors', []),
                'data_sources': score_data.get('sources', ['credit_bureau', 'transaction_history']),
                'confidence_level': score_data.get('confidence', 0.85),
                'next_review_date': score_data.get('next_review', datetime.now().isoformat())
            },
            'metadata': {
                'source_system': 'risk_engine',
                'version': '1.0',
                'calculation_method': 'ml_ensemble',
                'geographic_region': score_data.get('region', 'US')
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['risk-scores'],
                key=customer_id,
                value=event
            )
            
            record_metadata = future.get(timeout=10)
            logger.info(f"Risk score update event sent: {event['event_id']}")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send risk score event: {e}")
            raise
    
    def send_fraud_alert_event(self, customer_id: str, alert_data: Dict[str, Any]):
        """
        Send fraud alert event
        Critical real-time event for fraud detection
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': 'fraud_alert_triggered',
            'timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'priority': alert_data.get('priority', 'medium'),  # low, medium, high, critical
            'data': {
                'alert_type': alert_data.get('alert_type', 'unusual_activity'),
                'fraud_score': alert_data.get('fraud_score', 0.0),
                'risk_indicators': alert_data.get('indicators', []),
                'transaction_id': alert_data.get('transaction_id'),
                'suspected_amount': alert_data.get('amount', 0),
                'location': alert_data.get('location', 'unknown'),
                'device_fingerprint': alert_data.get('device_id', ''),
                'investigation_required': alert_data.get('investigation_required', True)
            },
            'metadata': {
                'source_system': 'fraud_detection',
                'version': '1.0',
                'detection_model': alert_data.get('model', 'anomaly_detection_v3'),
                'auto_block_recommended': alert_data.get('auto_block', False)
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['fraud-alerts'],
                key=customer_id,
                value=event,
                headers=[('priority', alert_data.get('priority', 'medium').encode())]
            )
            
            record_metadata = future.get(timeout=10)
            logger.info(f"Fraud alert event sent: {event['event_id']} (Priority: {event['priority']})")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send fraud alert event: {e}")
            raise
    
    def send_gdpr_event(self, customer_id: str, gdpr_data: Dict[str, Any]):
        """
        Send GDPR compliance event
        Required for EU customer data processing
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': gdpr_data.get('event_type', 'data_processing_consent'),
            'timestamp': datetime.now().isoformat(),
            'customer_id': customer_id,
            'data': {
                'consent_given': gdpr_data.get('consent', True),
                'consent_version': gdpr_data.get('consent_version', 'v2.1'),
                'data_categories': gdpr_data.get('categories', ['personal', 'financial']),
                'processing_purposes': gdpr_data.get('purposes', ['credit_assessment']),
                'retention_period_days': gdpr_data.get('retention_days', 365),
                'right_to_withdraw': gdpr_data.get('can_withdraw', True),
                'data_controller': gdpr_data.get('controller', 'financial_institution'),
                'legal_basis': gdpr_data.get('legal_basis', 'legitimate_interest')
            },
            'metadata': {
                'source_system': 'consent_management',
                'version': '1.0',
                'jurisdiction': gdpr_data.get('jurisdiction', 'EU'),
                'compliance_framework': 'GDPR'
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['gdpr-events'],
                key=customer_id,
                value=event
            )
            
            record_metadata = future.get(timeout=10)
            logger.info(f"GDPR event sent: {event['event_id']}")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send GDPR event: {e}")
            raise
    
    def send_audit_event(self, user_id: str, action: str, audit_data: Dict[str, Any]):
        """
        Send audit trail event
        Required for regulatory compliance
        """
        event = {
            'event_id': str(uuid.uuid4()),
            'event_type': 'audit_trail',
            'timestamp': datetime.now().isoformat(),
            'user_id': user_id,
            'data': {
                'action': action,
                'resource_type': audit_data.get('resource_type', 'customer_data'),
                'resource_id': audit_data.get('resource_id', ''),
                'before_state': audit_data.get('before', {}),
                'after_state': audit_data.get('after', {}),
                'ip_address': audit_data.get('ip_address', ''),
                'user_agent': audit_data.get('user_agent', ''),
                'session_id': audit_data.get('session_id', ''),
                'success': audit_data.get('success', True),
                'failure_reason': audit_data.get('failure_reason', '')
            },
            'metadata': {
                'source_system': audit_data.get('system', 'financial_platform'),
                'version': '1.0',
                'compliance_requirement': 'SOX, GDPR, BASEL_III',
                'retention_years': 7  # Financial services requirement
            }
        }
        
        try:
            future = self.producer.send(
                topic=self.topics['audit-trail'],
                key=user_id,
                value=event
            )
            
            record_metadata = future.get(timeout=10)
            logger.info(f"Audit event sent: {event['event_id']}")
            
            return event['event_id']
            
        except KafkaError as e:
            logger.error(f"Failed to send audit event: {e}")
            raise
    
    def close(self):
        """Close producer and flush remaining messages"""
        self.producer.flush()
        self.producer.close()
        logger.info("Kafka producer closed")


def main():
    """Demo of real-time credit events streaming"""
    
    producer = CreditEventsProducer()
    
    try:
        # Simulate real-time credit application flow
        print("Simulating real-time credit events...")
        
        # 1. Credit application submitted
        application_id = producer.send_credit_application_event(
            customer_id="CUST_123456",
            application_data={
                'amount': 25000,
                'loan_type': 'personal',
                'term_months': 60,
                'annual_income': 75000,
                'employment_status': 'employed',
                'channel': 'mobile_app',
                'region': 'US'
            }
        )
        
        # 2. Risk score calculated
        producer.send_risk_score_update_event(
            customer_id="CUST_123456",
            score_data={
                'score': 0.25,  # Low risk
                'previous_score': 0.30,
                'score_change': -0.05,
                'sources': ['credit_bureau', 'bank_history', 'income_verification'],
                'confidence': 0.92,
                'region': 'US'
            }
        )
        
        # 3. Credit decision made
        producer.send_credit_decision_event(
            customer_id="CUST_123456",
            application_id=application_id,
            decision_data={
                'decision': 'approved',
                'reason': 'automated_approval',
                'approved_amount': 25000,
                'interest_rate': 5.99,
                'credit_score': 720,
                'risk_tier': 'prime',
                'processing_time_ms': 245,
                'model_version': 'v2.1'
            }
        )
        
        # 4. GDPR consent (for EU customer)
        producer.send_gdpr_event(
            customer_id="CUST_EU_789",
            gdpr_data={
                'event_type': 'consent_given',
                'consent': True,
                'categories': ['personal', 'financial', 'credit_history'],
                'purposes': ['credit_assessment', 'risk_monitoring'],
                'retention_days': 365,
                'jurisdiction': 'EU'
            }
        )
        
        # 5. Fraud alert (suspicious activity)
        producer.send_fraud_alert_event(
            customer_id="CUST_987654",
            alert_data={
                'alert_type': 'unusual_spending_pattern',
                'fraud_score': 0.75,
                'indicators': ['high_velocity_transactions', 'new_merchant_category'],
                'amount': 5000,
                'location': 'foreign_country',
                'priority': 'high',
                'investigation_required': True
            }
        )
        
        # 6. Audit trail
        producer.send_audit_event(
            user_id="analyst_001",
            action="customer_data_access",
            audit_data={
                'resource_type': 'customer_profile',
                'resource_id': 'CUST_123456',
                'ip_address': '10.0.1.50',
                'system': 'risk_dashboard',
                'success': True
            }
        )
        
        print("\n✓ All real-time events sent successfully")
        print("Events are now available for:")
        print("  - Real-time fraud detection")
        print("  - Instant credit decisions") 
        print("  - Risk monitoring alerts")
        print("  - GDPR compliance tracking")
        print("  - Regulatory audit trails")
        
    except Exception as e:
        logger.error(f"Error in event streaming: {e}")
        raise
    
    finally:
        producer.close()


if __name__ == "__main__":
    main()
